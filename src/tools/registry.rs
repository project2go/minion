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
use crate::tools::policy::ToolPolicy;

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
    /// Which of those tools this view may actually use. A registry is built
    /// once per process and then *narrowed* per worker, so the policy lives
    /// here rather than in the loop: there is no code path that reaches a tool
    /// without passing through it.
    policy: ToolPolicy,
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
        // Registering into an already-narrowed view (a worker adding its own
        // team tools, say) must not smuggle a schema past the policy: the
        // advertised set is always a subset of the permitted set.
        if !self.policy.permits(&definition.name) {
            self.tools.insert(tool.name().to_string(), tool);
            return self;
        }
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

    /// A view of the same tools under a narrower policy.
    ///
    /// The tools themselves are shared (`Arc`), so giving eight workers eight
    /// different toolbelts costs eight small maps -- not eight HTTP clients,
    /// eight connection pools, and eight MCP child processes.
    pub fn with_policy(&self, policy: ToolPolicy) -> Self {
        let definitions = self
            .definitions
            .iter()
            .filter(|d| policy.permits(&d.name))
            .cloned()
            .collect();
        Self {
            tools: self.tools.clone(),
            definitions,
            policy,
        }
    }

    /// The policy this view enforces.
    pub fn policy(&self) -> &ToolPolicy {
        &self.policy
    }

    /// Schemas advertised to the model. Denied tools are absent -- the model is
    /// never shown a capability it cannot use.
    pub fn definitions(&self) -> &[ToolDefinition] {
        &self.definitions
    }

    /// Permitted tool names, sorted.
    pub fn names(&self) -> Vec<&str> {
        self.tools
            .keys()
            .filter(|name| self.policy.permits(name))
            .map(String::as_str)
            .collect()
    }

    /// Every registered name, including ones this view may not call.
    pub fn all_names(&self) -> Vec<&str> {
        self.tools.keys().map(String::as_str).collect()
    }

    pub fn len(&self) -> usize {
        self.names().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Dispatch a call by name.
    ///
    /// Policy is re-checked here and not only at advertisement time: a model
    /// can name a tool it was never shown, and "I did not offer it" is not a
    /// guarantee.
    pub async fn invoke(&self, name: &str, arguments: serde_json::Value) -> Result<String> {
        if !self.policy.permits(name) {
            return Err(MinionError::ToolRejected {
                tool: name.to_string(),
                reason: self.policy.refusal(name),
            });
        }
        let tool = self
            .tools
            .get(name)
            .ok_or_else(|| MinionError::UnknownTool(name.to_string()))?;
        tool.invoke(arguments).await
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod testing {
    use super::*;

    /// How a test double should behave when called.
    #[derive(Default)]
    pub enum Behaviour {
        /// Echo the arguments back.
        #[default]
        Echo,
        /// Fail with a fixed message.
        Fail(String),
        /// Return a payload of the given size, for exercising output caps.
        Big(usize),
        /// Take a while, for exercising deadlines.
        Slow(std::time::Duration),
        /// Never return -- the wedge every timeout exists to contain.
        Hang,
    }

    /// Records its invocations and behaves as configured.
    pub struct EchoTool {
        pub name: String,
        pub calls: std::sync::Mutex<Vec<serde_json::Value>>,
        pub behaviour: Behaviour,
    }

    impl EchoTool {
        fn with(name: &str, behaviour: Behaviour) -> Self {
            Self {
                name: name.to_string(),
                calls: std::sync::Mutex::new(Vec::new()),
                behaviour,
            }
        }

        pub fn new(name: &str) -> Self {
            Self::with(name, Behaviour::Echo)
        }

        pub fn failing(name: &str, message: &str) -> Self {
            Self::with(name, Behaviour::Fail(message.to_string()))
        }

        pub fn big(name: &str, bytes: usize) -> Self {
            Self::with(name, Behaviour::Big(bytes))
        }

        pub fn slow(name: &str, delay: std::time::Duration) -> Self {
            Self::with(name, Behaviour::Slow(delay))
        }

        pub fn hanging(name: &str) -> Self {
            Self::with(name, Behaviour::Hang)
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
            match &self.behaviour {
                Behaviour::Echo => Ok(format!("echo:{arguments}")),
                Behaviour::Fail(message) => Err(MinionError::ToolFailed {
                    tool: self.name.clone(),
                    source_message: message.clone(),
                }),
                Behaviour::Big(bytes) => Ok("x".repeat(*bytes)),
                Behaviour::Slow(delay) => {
                    tokio::time::sleep(*delay).await;
                    Ok(format!("echo:{arguments}"))
                }
                Behaviour::Hang => std::future::pending().await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::EchoTool;
    use super::*;
    use crate::tools::policy::ToolPolicy;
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

    #[tokio::test]
    async fn a_denied_tool_is_neither_advertised_nor_callable() {
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("file_access")));
        registry.register_dyn(Arc::new(EchoTool::new("sql_query")));

        let scoped = registry.with_policy(ToolPolicy::new::<&str>(&[], &["sql_query"]));

        assert_eq!(scoped.names(), vec!["file_access"]);
        assert_eq!(
            scoped.definitions().len(),
            1,
            "the model must not be shown a capability it cannot use"
        );

        let err = scoped
            .invoke("sql_query", serde_json::json!({}))
            .await
            .expect_err("a hallucinated call to a denied tool must be refused");
        assert!(matches!(err, MinionError::ToolRejected { .. }));
        assert!(err.to_string().contains("blocked by policy"));
    }

    #[tokio::test]
    async fn narrowing_shares_the_underlying_tools() {
        // Eight workers with eight toolbelts must not mean eight HTTP clients.
        let tool = Arc::new(EchoTool::new("probe"));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(tool.clone());

        let a = registry.with_policy(ToolPolicy::allow_all());
        let b = registry.with_policy(ToolPolicy::allow_all());

        a.invoke("probe", serde_json::json!({"n": 1}))
            .await
            .unwrap();
        b.invoke("probe", serde_json::json!({"n": 2}))
            .await
            .unwrap();

        assert_eq!(tool.call_count(), 2, "both views drove the same instance");
    }

    #[tokio::test]
    async fn an_allowlisted_view_hides_the_rest() {
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("alpha")));
        registry.register_dyn(Arc::new(EchoTool::new("beta")));

        let scoped = registry.with_policy(ToolPolicy::new(&["alpha"], &[]));

        assert_eq!(scoped.names(), vec!["alpha"]);
        assert_eq!(
            scoped.all_names(),
            vec!["alpha", "beta"],
            "still registered"
        );
        assert!(scoped.invoke("beta", serde_json::json!({})).await.is_err());
        assert!(scoped.invoke("alpha", serde_json::json!({})).await.is_ok());
    }

    #[tokio::test]
    async fn an_unrestricted_registry_behaves_as_before() {
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("alpha")));
        assert!(registry.policy().is_unrestricted());
        assert!(
            registry
                .invoke("alpha", serde_json::json!({}))
                .await
                .is_ok()
        );
        assert!(matches!(
            registry.invoke("ghost", serde_json::json!({})).await,
            Err(MinionError::UnknownTool(_))
        ));
    }

    #[tokio::test]
    async fn registering_into_a_narrowed_view_still_respects_the_policy() {
        // Workers add their own tools to a narrowed view at build time; a
        // denied name must not reappear in the advertised schemas.
        let registry = ToolRegistry::new();
        let mut scoped = registry.with_policy(ToolPolicy::new::<&str>(&[], &["team_delegate"]));
        scoped.register_dyn(Arc::new(EchoTool::new("team_delegate")));
        scoped.register_dyn(Arc::new(EchoTool::new("team_send")));

        assert_eq!(scoped.names(), vec!["team_send"]);
        assert_eq!(scoped.definitions().len(), 1);
        assert!(
            scoped
                .invoke("team_delegate", serde_json::json!({}))
                .await
                .is_err()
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
