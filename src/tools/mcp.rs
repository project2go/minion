//! `mcp_client` -- dynamically adopt tools from external MCP servers.
//!
//! Unlike the built-in tools, MCP tools have no Rust type: their names and
//! JSON schemas are discovered at runtime over the Model Context Protocol. Each
//! discovered tool is registered as an individual [`DynTool`], so from the
//! model's point of view an MCP tool is indistinguishable from a native one --
//! which is much easier for a model to use well than a single opaque
//! "call_mcp(server, tool, args)" meta-tool.
//!
//! Connection failures are logged and skipped rather than fatal: one
//! unreachable MCP server must not stop the agent from booting.

use std::sync::Arc;

use async_trait::async_trait;
use rig_core::completion::ToolDefinition;
use rmcp::model::CallToolRequestParams;
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::{StreamableHttpClientTransport, TokioChildProcess};
use rmcp::{ServiceExt, transport::ConfigureCommandExt};
use tracing::{info, warn};

use crate::config::McpServerConfig;
use crate::error::{MinionError, Result};
use crate::tools::registry::{DynTool, ToolRegistry};

/// A live MCP session. Held for the process lifetime; dropping it ends the
/// session (and kills a stdio child process).
pub type McpPeer = Arc<RunningService<RoleClient, ()>>;

/// One tool exposed by one MCP server.
pub struct McpTool {
    peer: McpPeer,
    /// Name advertised to the model (`server__tool`).
    exposed_name: String,
    /// Name on the remote server.
    remote_name: String,
    description: String,
    parameters: serde_json::Value,
}

impl McpTool {
    /// Build the name the model sees.
    ///
    /// Namespaced to avoid collisions between servers, and sanitized because
    /// providers restrict tool names to `[A-Za-z0-9_-]{1,64}`; a raw MCP name
    /// containing `.` or `/` would otherwise be rejected by the provider.
    pub fn exposed_name(server: &str, tool: &str) -> String {
        let sanitize = |s: &str| -> String {
            s.chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect()
        };

        let mut name = format!("{}__{}", sanitize(server), sanitize(tool));
        if name.len() > 64 {
            name.truncate(64);
        }
        name
    }
}

#[async_trait]
impl DynTool for McpTool {
    fn name(&self) -> &str {
        &self.exposed_name
    }

    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.exposed_name.clone(),
            description: self.description.clone(),
            parameters: self.parameters.clone(),
        }
    }

    async fn invoke(&self, arguments: serde_json::Value) -> Result<String> {
        // MCP requires an object for arguments; anything else is a model error.
        let arguments = match arguments {
            serde_json::Value::Object(map) => Some(map),
            serde_json::Value::Null => None,
            other => {
                return Err(MinionError::ToolFailed {
                    tool: self.exposed_name.clone(),
                    source_message: format!("expected a JSON object of arguments, got {other}"),
                });
            }
        };

        let mut params = CallToolRequestParams::new(self.remote_name.clone());
        params.arguments = arguments;

        let result = self
            .peer
            .call_tool(params)
            .await
            .map_err(|e| MinionError::Mcp(format!("{}: {e}", self.exposed_name)))?;

        let rendered = render_content(&result);

        // An MCP tool signalling `is_error` is a tool-level failure; report it
        // as such so the loop feeds it back rather than treating it as success.
        if result.is_error.unwrap_or(false) {
            return Err(MinionError::ToolFailed {
                tool: self.exposed_name.clone(),
                source_message: rendered,
            });
        }
        Ok(rendered)
    }
}

/// Flatten an MCP result into model-visible text.
///
/// Structured content wins when present -- it is strictly more useful to a
/// model than a prose rendering of the same data.
pub fn render_content(result: &rmcp::model::CallToolResult) -> String {
    if let Some(structured) = &result.structured_content {
        return structured.to_string();
    }

    let mut parts = Vec::new();
    for block in &result.content {
        match block {
            rmcp::model::ContentBlock::Text(text) => parts.push(text.text.clone()),
            rmcp::model::ContentBlock::Image(_) => parts.push("<image>".to_string()),
            rmcp::model::ContentBlock::Audio(_) => parts.push("<audio>".to_string()),
            rmcp::model::ContentBlock::Resource(_) => parts.push("<resource>".to_string()),
            rmcp::model::ContentBlock::ResourceLink(link) => {
                parts.push(format!("<resource: {}>", link.uri))
            }
            // `ContentBlock` is `#[non_exhaustive]`: a future MCP content kind
            // must degrade to a placeholder, not fail to compile or panic.
            _ => parts.push("<unsupported content>".to_string()),
        }
    }

    if parts.is_empty() {
        "<no content>".to_string()
    } else {
        parts.join("\n")
    }
}

/// Open a session to one configured MCP server.
pub async fn connect(config: &McpServerConfig, http: &reqwest::Client) -> Result<McpPeer> {
    let service = match config {
        McpServerConfig::Stdio { command, args, .. } => {
            let args = args.clone();
            let transport =
                TokioChildProcess::new(tokio::process::Command::new(command).configure(|cmd| {
                    cmd.args(&args);
                }))
                .map_err(|e| MinionError::Mcp(format!("failed to spawn `{command}`: {e}")))?;

            ().serve(transport)
                .await
                .map_err(|e| MinionError::Mcp(format!("stdio handshake failed: {e}")))?
        }
        McpServerConfig::Http {
            url, bearer_token, ..
        } => {
            let mut transport_config =
                rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
                    url.as_str(),
                );
            if let Some(token) = bearer_token {
                transport_config = transport_config.auth_header(token.clone());
            }
            // F5: the shared client, not a fresh one. Each `reqwest::Client`
            // carries its own rustls config, its own parsed root store and its
            // own connection pool, so one per MCP server is one trust-store
            // parse per MCP server -- on a path that already has to survive a
            // slow startup.
            let transport =
                StreamableHttpClientTransport::with_client(http.clone(), transport_config);

            ().serve(transport)
                .await
                .map_err(|e| MinionError::Mcp(format!("http handshake failed: {e}")))?
        }
    };

    Ok(Arc::new(service))
}

/// Connect to every configured server and register its tools.
///
/// Returns the live peers, which the caller must keep alive for as long as the
/// tools are usable. Failures are warnings, not errors: a degraded agent beats
/// an agent that will not start.
pub async fn register_all(
    registry: &mut ToolRegistry,
    servers: &[McpServerConfig],
    http: &reqwest::Client,
) -> Vec<McpPeer> {
    let mut peers = Vec::new();

    for server in servers {
        let name = server.name();
        let peer = match connect(server, http).await {
            Ok(peer) => peer,
            Err(error) => {
                warn!(server = name, %error, "could not connect to MCP server; skipping");
                continue;
            }
        };

        let tools = match peer.list_all_tools().await {
            Ok(tools) => tools,
            Err(error) => {
                warn!(server = name, %error, "could not list MCP tools; skipping");
                continue;
            }
        };

        let discovered = tools.len();
        for tool in tools {
            let exposed_name = McpTool::exposed_name(name, &tool.name);
            registry.register_dyn(Arc::new(McpTool {
                peer: Arc::clone(&peer),
                exposed_name,
                remote_name: tool.name.to_string(),
                description: tool
                    .description
                    .map(|d| d.to_string())
                    .unwrap_or_else(|| format!("MCP tool `{}` from `{name}`", tool.name)),
                parameters: serde_json::Value::Object((*tool.input_schema).clone()),
            }));
        }

        info!(server = name, tools = discovered, "registered MCP tools");
        peers.push(peer);
    }

    peers
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::model::{CallToolResult, ContentBlock};

    #[test]
    fn names_are_namespaced_by_server() {
        // Two servers may both expose `search`; without namespacing the second
        // registration would silently shadow the first.
        assert_eq!(McpTool::exposed_name("crm", "search"), "crm__search");
        assert_eq!(McpTool::exposed_name("docs", "search"), "docs__search");
    }

    #[test]
    fn names_are_sanitized_for_provider_constraints() {
        // Providers reject anything outside [A-Za-z0-9_-].
        assert_eq!(
            McpTool::exposed_name("my.server", "list/files"),
            "my_server__list_files"
        );
        assert_eq!(McpTool::exposed_name("a b", "c:d"), "a_b__c_d");
    }

    #[test]
    fn overlong_names_are_truncated_to_the_provider_limit() {
        let name = McpTool::exposed_name(&"s".repeat(40), &"t".repeat(40));
        assert_eq!(name.len(), 64, "provider limit is 64 characters");
    }

    #[test]
    fn structured_content_is_preferred_over_prose() {
        let mut result = CallToolResult::success(vec![ContentBlock::text("ignore me")]);
        result.structured_content = Some(serde_json::json!({"rows": 3}));
        assert_eq!(render_content(&result), r#"{"rows":3}"#);
    }

    #[test]
    fn text_blocks_are_joined() {
        let result = CallToolResult::success(vec![
            ContentBlock::text("line one"),
            ContentBlock::text("line two"),
        ]);
        assert_eq!(render_content(&result), "line one\nline two");
    }

    #[test]
    fn empty_content_is_reported_explicitly() {
        // An empty string would read to the model as a successful no-op.
        let result = CallToolResult::success(vec![]);
        assert_eq!(render_content(&result), "<no content>");
    }
}
