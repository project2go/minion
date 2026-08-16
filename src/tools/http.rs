//! `http_request` -- outbound REST calls.
//!
//! The model chooses the URL, so egress is governed by an optional host
//! allowlist. When the allowlist is non-empty it is a hard boundary: an
//! unlisted host is refused before any connection is opened, which prevents
//! both data exfiltration and SSRF against internal metadata endpoints.

use std::time::Duration;

use reqwest::Client;
use rig_core::tool::PortableTool;
use serde::Deserialize;
use thiserror::Error;

/// Cap on the response body we feed back to the model.
///
/// A 40MB response would blow the context window and the bill; truncation is
/// strictly better than failure because the head of a response is usually the
/// informative part.
const MAX_BODY_BYTES: usize = 64 * 1024;

#[derive(Debug, Deserialize)]
pub struct HttpArgs {
    /// Absolute URL to call.
    pub url: String,
    /// HTTP method; defaults to GET.
    #[serde(default = "default_method")]
    pub method: String,
    /// Optional JSON body (for POST/PUT/PATCH).
    #[serde(default)]
    pub body: Option<serde_json::Value>,
    /// Optional extra headers.
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
}

fn default_method() -> String {
    "GET".to_string()
}

#[derive(Debug, Error)]
pub enum HttpError {
    #[error("invalid url `{url}`: {reason}")]
    InvalidUrl { url: String, reason: String },
    #[error("host `{host}` is not in the allowlist")]
    HostNotAllowed { host: String },
    #[error("unsupported method `{0}`")]
    UnsupportedMethod(String),
    #[error("invalid header `{0}`")]
    InvalidHeader(String),
    #[error("request failed: {0}")]
    Request(String),
}

/// The HTTP tool. Holds one pooled `reqwest::Client` for the process.
pub struct HttpTool {
    client: Client,
    /// Empty means "no restriction".
    allowed_hosts: Vec<String>,
}

impl HttpTool {
    pub fn new(allowed_hosts: Vec<String>, timeout_secs: u64) -> Result<Self, HttpError> {
        // This tool keeps its own client because its timeout policy differs from
        // the provider client's, so it needs the provider installed too.
        crate::install_crypto_provider();
        let client = Client::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .user_agent(concat!("minion/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| HttpError::Request(e.to_string()))?;
        Ok(Self {
            client,
            allowed_hosts,
        })
    }

    /// Enforce the egress policy. Separated from the request so the policy is
    /// testable without a network.
    pub fn check_allowed(&self, url: &str) -> Result<String, HttpError> {
        let parsed = reqwest::Url::parse(url).map_err(|e| HttpError::InvalidUrl {
            url: url.to_string(),
            reason: e.to_string(),
        })?;

        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(HttpError::InvalidUrl {
                url: url.to_string(),
                reason: format!("unsupported scheme `{}`", parsed.scheme()),
            });
        }

        let host = parsed
            .host_str()
            .ok_or_else(|| HttpError::InvalidUrl {
                url: url.to_string(),
                reason: "missing host".into(),
            })?
            .to_ascii_lowercase();

        if self.allowed_hosts.is_empty() {
            return Ok(host);
        }

        // Exact host match, or a `.suffix` match so `api.acme.com` can be
        // permitted by listing `.acme.com` without also allowing `evilacme.com`.
        let permitted = self.allowed_hosts.iter().any(|allowed| {
            let allowed = allowed.trim().to_ascii_lowercase();
            match allowed.strip_prefix('.') {
                Some(suffix) => host == suffix || host.ends_with(&format!(".{suffix}")),
                None => host == allowed,
            }
        });

        if permitted {
            Ok(host)
        } else {
            Err(HttpError::HostNotAllowed { host })
        }
    }
}

impl PortableTool for HttpTool {
    const NAME: &'static str = "http_request";
    type Args = HttpArgs;
    type Output = serde_json::Value;
    type Error = HttpError;

    fn description(&self) -> String {
        let scope = if self.allowed_hosts.is_empty() {
            "Any host may be called.".to_string()
        } else {
            format!(
                "Only these hosts may be called: {}.",
                self.allowed_hosts.join(", ")
            )
        };
        format!("Make an HTTP request to a REST API and return status, headers, and body. {scope}")
    }

    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "url": {"type": "string", "description": "Absolute http(s) URL."},
                "method": {
                    "type": "string",
                    "enum": ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"],
                    "description": "HTTP method. Defaults to GET."
                },
                "body": {
                    "type": "object",
                    "description": "JSON request body, for POST/PUT/PATCH."
                },
                "headers": {
                    "type": "object",
                    "additionalProperties": {"type": "string"},
                    "description": "Additional request headers."
                }
            },
            "required": ["url"]
        })
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        self.check_allowed(&args.url)?;

        let method = match args.method.to_ascii_uppercase().as_str() {
            "GET" => reqwest::Method::GET,
            "POST" => reqwest::Method::POST,
            "PUT" => reqwest::Method::PUT,
            "PATCH" => reqwest::Method::PATCH,
            "DELETE" => reqwest::Method::DELETE,
            "HEAD" => reqwest::Method::HEAD,
            other => return Err(HttpError::UnsupportedMethod(other.to_string())),
        };

        let mut request = self.client.request(method, &args.url);
        for (key, value) in &args.headers {
            request = request.header(
                reqwest::header::HeaderName::from_bytes(key.as_bytes())
                    .map_err(|_| HttpError::InvalidHeader(key.clone()))?,
                reqwest::header::HeaderValue::from_str(value)
                    .map_err(|_| HttpError::InvalidHeader(key.clone()))?,
            );
        }
        if let Some(body) = &args.body {
            request = request.json(body);
        }

        let response = request
            .send()
            .await
            .map_err(|e| HttpError::Request(e.to_string()))?;

        let status = response.status().as_u16();
        let headers: std::collections::BTreeMap<String, String> = response
            .headers()
            .iter()
            .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.to_string(), v.to_string())))
            .collect();

        let text = response
            .text()
            .await
            .map_err(|e| HttpError::Request(e.to_string()))?;
        let truncated = text.len() > MAX_BODY_BYTES;
        let body = if truncated {
            // Slice on a char boundary; `text` may be UTF-8 multibyte.
            let mut end = MAX_BODY_BYTES;
            while end > 0 && !text.is_char_boundary(end) {
                end -= 1;
            }
            &text[..end]
        } else {
            text.as_str()
        };

        // Hand back parsed JSON when possible so the model sees structure
        // rather than an escaped string.
        let parsed: Option<serde_json::Value> = serde_json::from_str(body).ok();

        Ok(serde_json::json!({
            "status": status,
            "ok": (200..300).contains(&status),
            "headers": headers,
            "truncated": truncated,
            "body": parsed.unwrap_or_else(|| serde_json::Value::String(body.to_string())),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(hosts: &[&str]) -> HttpTool {
        HttpTool::new(hosts.iter().map(|s| s.to_string()).collect(), 5).unwrap()
    }

    #[test]
    fn empty_allowlist_permits_any_host() {
        assert!(tool(&[]).check_allowed("https://example.com/x").is_ok());
    }

    #[test]
    fn unlisted_host_is_refused() {
        let err = tool(&["api.acme.com"])
            .check_allowed("https://evil.example/steal")
            .unwrap_err();
        assert!(matches!(err, HttpError::HostNotAllowed { .. }));
    }

    #[test]
    fn listed_host_is_permitted_case_insensitively() {
        assert!(
            tool(&["api.acme.com"])
                .check_allowed("https://API.Acme.Com/v1/users")
                .is_ok()
        );
    }

    #[test]
    fn suffix_rules_do_not_leak_to_lookalike_domains() {
        // The classic bug: naive `ends_with("acme.com")` would let
        // `evilacme.com` through. It must not.
        let tool = tool(&[".acme.com"]);
        assert!(tool.check_allowed("https://api.acme.com/x").is_ok());
        assert!(tool.check_allowed("https://acme.com/x").is_ok());
        assert!(matches!(
            tool.check_allowed("https://evilacme.com/x"),
            Err(HttpError::HostNotAllowed { .. })
        ));
    }

    #[test]
    fn non_http_schemes_are_refused() {
        // `file://` would turn the HTTP tool into an unsandboxed file reader.
        for url in ["file:///etc/passwd", "ftp://host/x", "gopher://x"] {
            assert!(
                matches!(
                    tool(&[]).check_allowed(url),
                    Err(HttpError::InvalidUrl { .. })
                ),
                "{url} must be refused"
            );
        }
    }

    #[test]
    fn malformed_urls_are_refused() {
        assert!(matches!(
            tool(&[]).check_allowed("not a url"),
            Err(HttpError::InvalidUrl { .. })
        ));
    }

    #[tokio::test]
    async fn disallowed_host_fails_before_any_connection() {
        // Uses a port nothing is listening on: if the guard were bypassed this
        // would fail with a connection error instead of a policy error.
        let err = tool(&["allowed.internal"])
            .call(HttpArgs {
                url: "http://127.0.0.1:1/secret".into(),
                method: "GET".into(),
                body: None,
                headers: Default::default(),
            })
            .await
            .expect_err("policy must reject");
        assert!(matches!(err, HttpError::HostNotAllowed { .. }));
    }

    #[tokio::test]
    async fn unsupported_method_is_rejected() {
        let err = tool(&[])
            .call(HttpArgs {
                url: "https://example.com".into(),
                method: "TRACE".into(),
                body: None,
                headers: Default::default(),
            })
            .await
            .expect_err("TRACE is not offered");
        assert!(matches!(err, HttpError::UnsupportedMethod(_)));
    }

    #[test]
    fn description_names_the_allowed_hosts() {
        assert!(tool(&["a.com", "b.com"]).description().contains("a.com"));
        assert!(tool(&[]).description().contains("Any host"));
    }

    #[test]
    fn schema_defaults_method_to_get() {
        let args: HttpArgs = serde_json::from_value(serde_json::json!({"url": "https://x.com"}))
            .expect("method is optional");
        assert_eq!(args.method, "GET");
    }
}
