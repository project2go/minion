//! `file_access` -- sandboxed asynchronous local file I/O.
//!
//! The sandbox is the entire point of this module. A model that can be talked
//! into reading `../../etc/shadow` is a security incident, so path resolution
//! is enforced in Rust and is deliberately paranoid:
//!
//!   * absolute paths are refused outright;
//!   * `..` is resolved *lexically* and may never climb above the root;
//!   * once resolved, an existing path is canonicalized and re-checked, which
//!     is what catches a symlink pointing outside the root;
//!   * writes are opt-in, and every read/write is size-capped.

use std::path::{Component, Path, PathBuf};

use rig_core::tool::PortableTool;
use serde::Deserialize;
use thiserror::Error;
use tokio::io::AsyncReadExt;

/// Operations the model may request.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum FileOp {
    Read,
    Write,
    Append,
    List,
    Exists,
}

#[derive(Debug, Deserialize)]
pub struct FileArgs {
    /// What to do.
    pub operation: FileOp,
    /// Path relative to the configured sandbox root.
    pub path: String,
    /// Content for `write`/`append`.
    #[serde(default)]
    pub content: Option<String>,
}

#[derive(Debug, Error)]
pub enum FileError {
    #[error("path escapes the sandbox root: {0}")]
    Escape(String),
    #[error("absolute paths are not permitted: {0}")]
    Absolute(String),
    #[error("writes are disabled (set tools.file_write_enabled=true)")]
    WritesDisabled,
    #[error("{operation} requires the `content` field")]
    MissingContent { operation: &'static str },
    #[error("{kind} of {bytes} bytes exceeds the {limit} byte limit")]
    TooLarge {
        kind: &'static str,
        bytes: usize,
        limit: usize,
    },
    #[error("io error on {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
}

/// The sandboxed file tool.
pub struct FileTool {
    root: PathBuf,
    write_enabled: bool,
    max_bytes: usize,
}

impl FileTool {
    pub fn new(root: impl Into<PathBuf>, write_enabled: bool, max_bytes: usize) -> Self {
        Self {
            root: root.into(),
            write_enabled,
            max_bytes,
        }
    }

    /// Resolve a model-supplied path against the sandbox root.
    ///
    /// Kept separate from the I/O so the containment rules can be tested
    /// exhaustively without touching the filesystem for the rejection cases.
    pub fn resolve(&self, requested: &str) -> Result<PathBuf, FileError> {
        let candidate = Path::new(requested);
        if candidate.is_absolute() {
            return Err(FileError::Absolute(requested.to_string()));
        }

        // Lexical normalization: never trust the filesystem to keep us in.
        let mut normalized = PathBuf::new();
        for component in candidate.components() {
            match component {
                Component::Normal(part) => normalized.push(part),
                Component::CurDir => {}
                Component::ParentDir => {
                    // Popping an empty buffer means we just climbed above root.
                    if !normalized.pop() {
                        return Err(FileError::Escape(requested.to_string()));
                    }
                }
                Component::RootDir | Component::Prefix(_) => {
                    return Err(FileError::Absolute(requested.to_string()));
                }
            }
        }

        // The root may itself be relative or contain symlinks; canonicalize it
        // so the containment comparison below is meaningful.
        let root = self
            .root
            .canonicalize()
            .unwrap_or_else(|_| self.root.clone());
        let full = root.join(&normalized);

        // A path that already exists might be a symlink out of the sandbox.
        // Non-existent paths (a `write` target) have nothing to canonicalize,
        // and the lexical check above already covers them.
        if let Ok(canonical) = full.canonicalize()
            && !canonical.starts_with(&root)
        {
            return Err(FileError::Escape(requested.to_string()));
        }

        Ok(full)
    }

    async fn read(&self, path: &Path) -> Result<serde_json::Value, FileError> {
        let io_err = |source| FileError::Io {
            path: path.display().to_string(),
            source,
        };

        let file = tokio::fs::File::open(path).await.map_err(io_err)?;
        let size = file.metadata().await.map_err(io_err)?.len() as usize;
        if size > self.max_bytes {
            return Err(FileError::TooLarge {
                kind: "read",
                bytes: size,
                limit: self.max_bytes,
            });
        }

        // Read through a capped buffer rather than `read_to_string` so a file
        // that grows between stat and read still cannot blow up memory.
        let mut buffer = Vec::with_capacity(size.min(self.max_bytes));
        file.take(self.max_bytes as u64 + 1)
            .read_to_end(&mut buffer)
            .await
            .map_err(io_err)?;
        if buffer.len() > self.max_bytes {
            return Err(FileError::TooLarge {
                kind: "read",
                bytes: buffer.len(),
                limit: self.max_bytes,
            });
        }

        Ok(serde_json::json!({
            "path": path.display().to_string(),
            "bytes": buffer.len(),
            "content": String::from_utf8_lossy(&buffer),
        }))
    }

    async fn write(
        &self,
        path: &Path,
        content: &str,
        append: bool,
    ) -> Result<serde_json::Value, FileError> {
        if !self.write_enabled {
            return Err(FileError::WritesDisabled);
        }
        if content.len() > self.max_bytes {
            return Err(FileError::TooLarge {
                kind: "write",
                bytes: content.len(),
                limit: self.max_bytes,
            });
        }

        let io_err = |source| FileError::Io {
            path: path.display().to_string(),
            source,
        };

        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(io_err)?;
        }

        if append {
            use tokio::io::AsyncWriteExt;
            let mut file = tokio::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .await
                .map_err(io_err)?;
            file.write_all(content.as_bytes()).await.map_err(io_err)?;
            file.flush().await.map_err(io_err)?;
        } else {
            tokio::fs::write(path, content).await.map_err(io_err)?;
        }

        Ok(serde_json::json!({
            "path": path.display().to_string(),
            "bytes_written": content.len(),
            "mode": if append { "append" } else { "write" },
        }))
    }

    async fn list(&self, path: &Path) -> Result<serde_json::Value, FileError> {
        let io_err = |source| FileError::Io {
            path: path.display().to_string(),
            source,
        };

        let mut entries = tokio::fs::read_dir(path).await.map_err(io_err)?;
        let mut items = Vec::new();
        while let Some(entry) = entries.next_entry().await.map_err(io_err)? {
            let meta = entry.metadata().await.map_err(io_err)?;
            items.push(serde_json::json!({
                "name": entry.file_name().to_string_lossy(),
                "is_dir": meta.is_dir(),
                "bytes": meta.len(),
            }));
        }
        Ok(serde_json::json!({ "path": path.display().to_string(), "entries": items }))
    }
}

impl PortableTool for FileTool {
    const NAME: &'static str = "file_access";
    type Args = FileArgs;
    type Output = serde_json::Value;
    type Error = FileError;

    fn description(&self) -> String {
        format!(
            "Read, write, append, list, or check local files. All paths are relative to the \
             sandbox root and cannot escape it. Writing is currently {}. Max {} bytes per call.",
            if self.write_enabled {
                "enabled"
            } else {
                "DISABLED (read-only)"
            },
            self.max_bytes
        )
    }

    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "operation": {
                    "type": "string",
                    "enum": ["read", "write", "append", "list", "exists"],
                    "description": "The file operation to perform."
                },
                "path": {
                    "type": "string",
                    "description": "Path relative to the sandbox root, e.g. `reports/day.csv`."
                },
                "content": {
                    "type": "string",
                    "description": "Content to write. Required for `write` and `append`."
                }
            },
            "required": ["operation", "path"]
        })
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let path = self.resolve(&args.path)?;
        match args.operation {
            FileOp::Read => self.read(&path).await,
            FileOp::Write | FileOp::Append => {
                let append = args.operation == FileOp::Append;
                let content = args.content.as_deref().ok_or(FileError::MissingContent {
                    operation: if append { "append" } else { "write" },
                })?;
                self.write(&path, content, append).await
            }
            FileOp::List => self.list(&path).await,
            FileOp::Exists => Ok(serde_json::json!({
                "path": path.display().to_string(),
                "exists": tokio::fs::try_exists(&path).await.unwrap_or(false),
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn tool(dir: &TempDir, write_enabled: bool) -> FileTool {
        FileTool::new(dir.path(), write_enabled, 1024)
    }

    #[test]
    fn absolute_paths_are_refused() {
        let dir = TempDir::new().unwrap();
        let err = tool(&dir, false).resolve("/etc/passwd").unwrap_err();
        assert!(matches!(err, FileError::Absolute(_)));
    }

    #[test]
    fn parent_traversal_cannot_climb_above_root() {
        let dir = TempDir::new().unwrap();
        let tool = tool(&dir, false);
        for attempt in [
            "../secrets",
            "../../etc/passwd",
            "a/../../outside",
            "./../../x",
        ] {
            assert!(
                matches!(tool.resolve(attempt), Err(FileError::Escape(_))),
                "{attempt} must be rejected"
            );
        }
    }

    #[test]
    fn interior_traversal_that_stays_inside_is_allowed() {
        // `a/../b` never leaves the sandbox, so refusing it would be needless.
        let dir = TempDir::new().unwrap();
        let resolved = tool(&dir, false).resolve("a/../b.txt").expect("allowed");
        assert!(resolved.starts_with(dir.path().canonicalize().unwrap()));
        assert!(resolved.ends_with("b.txt"));
    }

    #[tokio::test]
    async fn symlink_out_of_the_sandbox_is_refused() {
        // The lexical check alone would happily accept this path; only the
        // post-canonicalization check catches it.
        let dir = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let secret = outside.path().join("secret.txt");
        tokio::fs::write(&secret, "classified").await.unwrap();
        std::os::unix::fs::symlink(&secret, dir.path().join("link.txt")).unwrap();

        let err = tool(&dir, false).resolve("link.txt").unwrap_err();
        assert!(matches!(err, FileError::Escape(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn read_returns_content_and_size() {
        let dir = TempDir::new().unwrap();
        tokio::fs::write(dir.path().join("hello.txt"), "world")
            .await
            .unwrap();

        let out = tool(&dir, false)
            .call(FileArgs {
                operation: FileOp::Read,
                path: "hello.txt".into(),
                content: None,
            })
            .await
            .expect("read succeeds");

        assert_eq!(out["content"], "world");
        assert_eq!(out["bytes"], 5);
    }

    #[tokio::test]
    async fn writes_are_refused_when_disabled() {
        let dir = TempDir::new().unwrap();
        let err = tool(&dir, false)
            .call(FileArgs {
                operation: FileOp::Write,
                path: "out.txt".into(),
                content: Some("data".into()),
            })
            .await
            .expect_err("writes are off by default");
        assert!(matches!(err, FileError::WritesDisabled));
        assert!(!dir.path().join("out.txt").exists());
    }

    #[tokio::test]
    async fn write_then_append_then_read_round_trips() {
        let dir = TempDir::new().unwrap();
        let tool = tool(&dir, true);

        tool.call(FileArgs {
            operation: FileOp::Write,
            path: "nested/report.txt".into(),
            content: Some("alpha".into()),
        })
        .await
        .expect("write creates parent dirs");

        tool.call(FileArgs {
            operation: FileOp::Append,
            path: "nested/report.txt".into(),
            content: Some("-beta".into()),
        })
        .await
        .expect("append succeeds");

        let out = tool
            .call(FileArgs {
                operation: FileOp::Read,
                path: "nested/report.txt".into(),
                content: None,
            })
            .await
            .expect("read succeeds");
        assert_eq!(out["content"], "alpha-beta");
    }

    #[tokio::test]
    async fn oversized_write_is_refused() {
        let dir = TempDir::new().unwrap();
        let tool = FileTool::new(dir.path(), true, 8);
        let err = tool
            .call(FileArgs {
                operation: FileOp::Write,
                path: "big.txt".into(),
                content: Some("x".repeat(64)),
            })
            .await
            .expect_err("must be capped");
        assert!(matches!(err, FileError::TooLarge { kind: "write", .. }));
    }

    #[tokio::test]
    async fn oversized_read_is_refused() {
        let dir = TempDir::new().unwrap();
        tokio::fs::write(dir.path().join("big.txt"), "x".repeat(64))
            .await
            .unwrap();
        let err = FileTool::new(dir.path(), false, 8)
            .call(FileArgs {
                operation: FileOp::Read,
                path: "big.txt".into(),
                content: None,
            })
            .await
            .expect_err("must be capped");
        assert!(matches!(err, FileError::TooLarge { kind: "read", .. }));
    }

    #[tokio::test]
    async fn write_without_content_is_a_clear_error() {
        let dir = TempDir::new().unwrap();
        let err = tool(&dir, true)
            .call(FileArgs {
                operation: FileOp::Write,
                path: "x.txt".into(),
                content: None,
            })
            .await
            .expect_err("content is required");
        assert!(matches!(err, FileError::MissingContent { .. }));
    }

    #[tokio::test]
    async fn list_and_exists_work() {
        let dir = TempDir::new().unwrap();
        tokio::fs::write(dir.path().join("a.txt"), "a")
            .await
            .unwrap();
        let tool = tool(&dir, false);

        let listed = tool
            .call(FileArgs {
                operation: FileOp::List,
                path: ".".into(),
                content: None,
            })
            .await
            .expect("list succeeds");
        assert_eq!(listed["entries"].as_array().unwrap().len(), 1);

        let exists = tool
            .call(FileArgs {
                operation: FileOp::Exists,
                path: "a.txt".into(),
                content: None,
            })
            .await
            .expect("exists succeeds");
        assert_eq!(exists["exists"], true);
    }

    #[test]
    fn description_tells_the_model_whether_writing_is_allowed() {
        // The model should not waste a turn attempting a write that the
        // runtime will refuse.
        let dir = TempDir::new().unwrap();
        assert!(tool(&dir, false).description().contains("DISABLED"));
        assert!(tool(&dir, true).description().contains("enabled"));
    }
}
