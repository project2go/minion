//! Type-erased tool registry.
//!
//! Tools are authored as typed [`PortableTool`] implementations (rig's tool
//! contract: a `Deserialize` argument struct plus an async `call`). The loop,
//! however, dispatches on a *name* that arrived as JSON from a model, so it
//! needs a uniform object-safe view. [`ToolRegistry`] provides exactly that,
//! erasing each typed tool behind [`DynTool`] once at registration time.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use rig_core::completion::ToolDefinition;
use rig_core::tool::{IntoToolOutput, PortableTool, portable_tool_definition};

use crate::error::{MinionError, Result};

/// Object-safe view of a tool: describe yourself, and run on raw JSON.
#[async_trait]
pub trait DynTool: Send + Sync {
    /// Name the model uses to call this tool.
    fn name(&self) -> &str;

    /// Provider-facing schema.
    fn definition(&self) -> ToolDefinition;

    /// Execute with raw JSON arguments, returning model-visible text.
    async fn invoke(&self, arguments: serde_json::Value) -> Result<String>;
}

/// Bridges a typed [`PortableTool`] into the erased [`DynTool`] world.
struct PortableAdapter<T> {
    inner: T,
}

#[async_trait]
impl<T> DynTool for PortableAdapter<T>
where
    T: PortableTool + Send + Sync + 'static,
    T::Args: Send,
    T::Output: Send + 'static,
{
    fn name(&self) -> &str {
        T::NAME
    }

    fn definition(&self) -> ToolDefinition {
        portable_tool_definition(&self.inner)
    }

    async fn invoke(&self, arguments: serde_json::Value) -> Result<String> {
        // Argument deserialization failures are *model* errors, not runtime
        // errors: the model emitted arguments that don't match the schema. They
        // are reported as tool failures so the loop can hand the message back
        // and let the model correct itself.
        let parsed: T::Args =
            serde_json::from_value(arguments).map_err(|e| MinionError::ToolFailed {
                tool: T::NAME.to_string(),
                source_message: format!("arguments did not match schema: {e}"),
            })?;

        let output = self
            .inner
            .call(parsed)
            .await
            .map_err(|e| MinionError::ToolFailed {
                tool: T::NAME.to_string(),
                source_message: e.to_string(),
            })?;

        let rendered = output
            .into_tool_output()
            .map_err(|e| MinionError::ToolFailed {
                tool: T::NAME.to_string(),
                source_message: format!("could not render tool output: {e}"),
            })?;

        Ok(rendered.render())
    }
}

/// The set of tools available to a run.
///
/// Cheap to clone behind an `Arc`; definitions are precomputed at registration
/// so the hot path never rebuilds JSON schemas per turn.
#[derive(Default)]
pub struct ToolRegistry {
    tools: BTreeMap<String, Arc<dyn DynTool>>,
    definitions: Vec<ToolDefinition>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a typed tool implementing rig's [`PortableTool`] contract.
    pub fn register<T>(&mut self, tool: T) -> &mut Self
    where
        T: PortableTool + Send + Sync + 'static,
        T::Args: Send,
        T::Output: Send + 'static,
    {
        self.register_dyn(Arc::new(PortableAdapter { inner: tool }))
    }

    /// Register an already-erased tool (used for MCP tools, whose schemas are
    /// discovered at runtime and therefore have no Rust type).
    pub fn register_dyn(&mut self, tool: Arc<dyn DynTool>) -> &mut Self {
        let definition = tool.definition();
        // Last registration wins, so replace rather than duplicate the schema.
        if let Some(existing) = self
            .definitions
            .iter_mut()
            .find(|d| d.name == definition.name)
        {
            *existing = definition;
        } else {
            self.definitions.push(definition);
        }
        self.tools.insert(tool.name().to_string(), tool);
        self
    }

    /// Schemas advertised to the model.
    pub fn definitions(&self) -> &[ToolDefinition] {
        &self.definitions
    }

    /// Registered tool names, sorted.
    pub fn names(&self) -> Vec<&str> {
        self.tools.keys().map(String::as_str).collect()
    }

    pub fn len(&self) -> usize {
        self.tools.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tools.is_empty()
    }

    /// Dispatch a call by name.
    pub async fn invoke(&self, name: &str, arguments: serde_json::Value) -> Result<String> {
        let tool = self
            .tools
            .get(name)
            .ok_or_else(|| MinionError::UnknownTool(name.to_string()))?;
        tool.invoke(arguments).await
    }
}

#[cfg(test)]
pub mod testing {
    use super::*;

    /// Records its invocations and echoes its arguments back.
    pub struct EchoTool {
        pub name: String,
        pub calls: std::sync::Mutex<Vec<serde_json::Value>>,
        pub fail_with: Option<String>,
    }

    impl EchoTool {
        pub fn new(name: &str) -> Self {
            Self {
                name: name.to_string(),
                calls: std::sync::Mutex::new(Vec::new()),
                fail_with: None,
            }
        }

        pub fn failing(name: &str, message: &str) -> Self {
            Self {
                name: name.to_string(),
                calls: std::sync::Mutex::new(Vec::new()),
                fail_with: Some(message.to_string()),
            }
        }

        pub fn call_count(&self) -> usize {
            self.calls.lock().unwrap().len()
        }
    }

    #[async_trait]
    impl DynTool for EchoTool {
        fn name(&self) -> &str {
            &self.name
        }

        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: self.name.clone(),
                description: "echoes its arguments".to_string(),
                parameters: serde_json::json!({"type": "object", "properties": {}}),
            }
        }

        async fn invoke(&self, arguments: serde_json::Value) -> Result<String> {
            self.calls.lock().unwrap().push(arguments.clone());
            match &self.fail_with {
                Some(message) => Err(MinionError::ToolFailed {
                    tool: self.name.clone(),
                    source_message: message.clone(),
                }),
                None => Ok(format!("echo:{arguments}")),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::EchoTool;
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct AddArgs {
        a: i64,
        b: i64,
    }

    struct AddTool;

    #[derive(Debug, thiserror::Error)]
    #[error("add failed")]
    struct AddError;

    impl PortableTool for AddTool {
        const NAME: &'static str = "add";
        type Args = AddArgs;
        type Output = serde_json::Value;
        type Error = AddError;

        fn description(&self) -> String {
            "adds two integers".into()
        }

        fn parameters(&self) -> serde_json::Value {
            serde_json::json!({
                "type": "object",
                "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}},
                "required": ["a", "b"]
            })
        }

        async fn call(&self, args: Self::Args) -> std::result::Result<Self::Output, Self::Error> {
            Ok(serde_json::json!({ "sum": args.a + args.b }))
        }
    }

    #[tokio::test]
    async fn typed_tool_round_trips_through_erasure() {
        let mut registry = ToolRegistry::new();
        registry.register(AddTool);

        let out = registry
            .invoke("add", serde_json::json!({"a": 2, "b": 3}))
            .await
            .expect("add succeeds");
        assert!(out.contains("5"), "expected the sum in {out}");

        let definition = &registry.definitions()[0];
        assert_eq!(definition.name, "add");
        assert_eq!(definition.description, "adds two integers");
        assert_eq!(definition.parameters["properties"]["a"]["type"], "integer");
    }

    #[tokio::test]
    async fn bad_arguments_surface_as_tool_failure_not_panic() {
        let mut registry = ToolRegistry::new();
        registry.register(AddTool);

        // The model hallucinated a string where an integer belongs.
        let err = registry
            .invoke("add", serde_json::json!({"a": "two", "b": 3}))
            .await
            .expect_err("must not panic or silently succeed");

        match err {
            MinionError::ToolFailed { tool, .. } => assert_eq!(tool, "add"),
            other => panic!("expected ToolFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unknown_tool_is_reported_by_name() {
        let registry = ToolRegistry::new();
        let err = registry
            .invoke("nope", serde_json::json!({}))
            .await
            .expect_err("unknown tool");
        assert!(matches!(err, MinionError::UnknownTool(name) if name == "nope"));
    }

    #[tokio::test]
    async fn re_registering_a_name_replaces_it_without_duplicating_schemas() {
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("dup")));
        registry.register_dyn(Arc::new(EchoTool::new("dup")));

        assert_eq!(registry.len(), 1);
        assert_eq!(
            registry.definitions().len(),
            1,
            "a duplicate schema would be sent to the model twice"
        );
    }

    #[test]
    fn definitions_track_registration() {
        let mut registry = ToolRegistry::new();
        assert!(registry.is_empty());
        registry.register_dyn(Arc::new(EchoTool::new("b")));
        registry.register_dyn(Arc::new(EchoTool::new("a")));
        assert_eq!(registry.len(), 2);
        assert_eq!(registry.names(), vec!["a", "b"]);
    }
}
