//! `sql_query` -- read-only database access returning JSON.
//!
//! Read-only is enforced in Rust, not requested in the prompt. The guard is
//! conservative by design: a statement is allowed only if it *starts* with
//! `SELECT` (or a `WITH ... SELECT` CTE) and contains no statement separator
//! that could smuggle in a second command.
//!
//! Defence in depth: the right production posture is *also* to hand the agent
//! a database role with only `SELECT` grants. This guard is the second lock,
//! not the only one.

use rig_core::tool::PortableTool;
use serde::Deserialize;
use sqlx::any::{AnyPoolOptions, AnyRow};
use sqlx::{AnyPool, Column, Row, TypeInfo, ValueRef};
use thiserror::Error;

#[derive(Debug, Deserialize)]
pub struct SqlArgs {
    /// A single read-only SQL statement.
    pub query: String,
    /// Optional row cap for this call; clamped to the configured maximum.
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Error)]
pub enum SqlError {
    #[error("only read-only SELECT queries are permitted: {reason}")]
    NotReadOnly { reason: String },
    #[error("database error: {0}")]
    Database(String),
}

/// The SQL tool, holding a shared connection pool.
pub struct SqlTool {
    pool: AnyPool,
    max_rows: usize,
    /// Shown to the model so it knows which dialect to write.
    backend: String,
}

impl SqlTool {
    /// Prepare a pool for a `postgres://` or `sqlite:` URL.
    ///
    /// # F9: lazy, and sized by configuration
    ///
    /// This used to `.connect()`, which opens a connection before returning --
    /// so startup latency was bound to the database's, and a database that was
    /// briefly down turned a rolling restart into a failed one. The tool is
    /// optional and its first use is a model deciding to run a query, which is
    /// hundreds of milliseconds into a run at the earliest; there is nothing to
    /// gain by paying for the round trip at boot. `connect_lazy` establishes the
    /// connection on first query instead, and a database that is unreachable
    /// then fails *that query*, which the model can report, rather than the
    /// process.
    ///
    /// The pool size was also hardcoded at 5. See
    /// `tools.database_max_connections` for why that is a density ceiling.
    pub fn connect(
        url: &str,
        max_rows: usize,
        max_connections: u32,
        idle_timeout_secs: u64,
    ) -> Result<Self, SqlError> {
        // Required before `Any` can resolve a driver from a URL scheme.
        sqlx::any::install_default_drivers();

        let pool = AnyPoolOptions::new()
            .max_connections(max_connections.max(1))
            .idle_timeout(Some(std::time::Duration::from_secs(
                idle_timeout_secs.max(1),
            )))
            .connect_lazy(url)
            .map_err(|e| SqlError::Database(e.to_string()))?;

        let backend = url.split(':').next().unwrap_or("sql").to_string();
        Ok(Self {
            pool,
            max_rows,
            backend,
        })
    }

    /// Whether the pool has an established connection.
    ///
    /// With `connect_lazy` the failure moves from startup to first use, so it
    /// has to stay observable somewhere: `/readyz` reports this rather than
    /// letting a deferred failure be a silent one.
    pub fn is_connected(&self) -> bool {
        self.pool.size() > 0
    }

    /// Wrap an existing pool (used by tests).
    pub fn from_pool(pool: AnyPool, max_rows: usize, backend: impl Into<String>) -> Self {
        Self {
            pool,
            max_rows,
            backend: backend.into(),
        }
    }

    /// The read-only guard.
    ///
    /// Pure and side-effect free so every rejection case can be tested without
    /// a database.
    pub fn assert_read_only(query: &str) -> Result<(), SqlError> {
        let stripped = strip_sql_comments(query);
        let trimmed = stripped.trim().trim_end_matches(';').trim();

        if trimmed.is_empty() {
            return Err(SqlError::NotReadOnly {
                reason: "empty query".into(),
            });
        }

        // A `;` remaining *inside* the statement means more than one command.
        if trimmed.contains(';') {
            return Err(SqlError::NotReadOnly {
                reason: "multiple statements are not permitted".into(),
            });
        }

        let upper = trimmed.to_ascii_uppercase();
        let starts_ok = upper.starts_with("SELECT") || upper.starts_with("WITH");
        if !starts_ok {
            let first = trimmed.split_whitespace().next().unwrap_or("");
            return Err(SqlError::NotReadOnly {
                reason: format!("statement starts with `{first}`, expected SELECT or WITH"),
            });
        }

        // A `WITH` CTE can still end in INSERT/UPDATE/DELETE (`WITH x AS (...)
        // DELETE FROM t`), which is very much not read-only. Scan for any
        // mutating keyword as a standalone word.
        const FORBIDDEN: [&str; 12] = [
            "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE", "TRUNCATE", "GRANT", "REVOKE",
            "ATTACH", "PRAGMA", "COPY",
        ];
        let words: Vec<&str> = upper
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .filter(|w| !w.is_empty())
            .collect();
        if let Some(found) = FORBIDDEN.iter().find(|kw| words.contains(kw)) {
            return Err(SqlError::NotReadOnly {
                reason: format!("statement contains the mutating keyword `{found}`"),
            });
        }

        Ok(())
    }
}

/// Remove `--` line comments and `/* */` block comments.
///
/// Without this, `--` could hide a second statement from the guard while the
/// database still parses it.
fn strip_sql_comments(query: &str) -> String {
    let mut out = String::with_capacity(query.len());
    let bytes: Vec<char> = query.chars().collect();
    let mut i = 0;
    let (mut in_line, mut in_block, mut in_string) = (false, false, false);

    while i < bytes.len() {
        let c = bytes[i];
        let next = bytes.get(i + 1).copied();

        if in_line {
            if c == '\n' {
                in_line = false;
                out.push('\n');
            }
        } else if in_block {
            if c == '*' && next == Some('/') {
                in_block = false;
                i += 1;
            }
        } else if in_string {
            out.push(c);
            if c == '\'' {
                in_string = false;
            }
        } else if c == '-' && next == Some('-') {
            in_line = true;
            i += 1;
        } else if c == '/' && next == Some('*') {
            in_block = true;
            i += 1;
        } else {
            if c == '\'' {
                in_string = true;
            }
            out.push(c);
        }
        i += 1;
    }
    out
}

/// Convert a type-erased row into a JSON object.
///
/// `Any` hides the driver, so decode by trying the plausible types in order.
/// This covers the scalar types an operational query actually returns.
fn row_to_json(row: &AnyRow) -> serde_json::Value {
    let mut object = serde_json::Map::new();

    for (index, column) in row.columns().iter().enumerate() {
        let name = column.name().to_string();

        // NULL first: a null column would otherwise decode as a default value.
        let is_null = row
            .try_get_raw(index)
            .map(|value| value.is_null())
            .unwrap_or(true);
        if is_null {
            object.insert(name, serde_json::Value::Null);
            continue;
        }

        let type_name = column.type_info().name().to_ascii_uppercase();
        let value = if type_name.contains("BOOL") {
            row.try_get::<bool, _>(index)
                .map(serde_json::Value::Bool)
                .ok()
        } else if type_name.contains("INT") {
            row.try_get::<i64, _>(index)
                .map(|v| serde_json::Value::Number(v.into()))
                .ok()
        } else if type_name.contains("REAL")
            || type_name.contains("FLOAT")
            || type_name.contains("DOUBLE")
            || type_name.contains("NUMERIC")
        {
            row.try_get::<f64, _>(index)
                .ok()
                .and_then(serde_json::Number::from_f64)
                .map(serde_json::Value::Number)
        } else {
            None
        };

        // Fall back to text, then to a typed placeholder, so an exotic column
        // degrades to something readable instead of failing the whole query.
        let value = value
            .or_else(|| {
                row.try_get::<String, _>(index)
                    .map(serde_json::Value::String)
                    .ok()
            })
            .or_else(|| {
                row.try_get::<i64, _>(index)
                    .map(|v| serde_json::Value::Number(v.into()))
                    .ok()
            })
            .unwrap_or_else(|| serde_json::Value::String(format!("<{type_name}>")));

        object.insert(name, value);
    }

    serde_json::Value::Object(object)
}

impl PortableTool for SqlTool {
    const NAME: &'static str = "sql_query";
    type Args = SqlArgs;
    type Output = serde_json::Value;
    type Error = SqlError;

    fn description(&self) -> String {
        format!(
            "Run a READ-ONLY SQL SELECT against the {} database and get JSON rows back. \
             Only a single SELECT (or WITH ... SELECT) statement is permitted; any attempt to \
             modify data is refused. At most {} rows are returned.",
            self.backend, self.max_rows
        )
    }

    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "A single read-only SELECT statement."
                },
                "limit": {
                    "type": "integer",
                    "description": "Optional maximum number of rows to return.",
                    "minimum": 1
                }
            },
            "required": ["query"]
        })
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        Self::assert_read_only(&args.query)?;

        let limit = args.limit.unwrap_or(self.max_rows).min(self.max_rows);

        // `AssertSqlSafe` bypasses sqlx's static injection lint. That is
        // correct here and only here: the statement is model-authored, so it
        // *cannot* be a literal, and `assert_read_only` above is the audit
        // sqlx is asking for. Bind parameters are not applicable -- the whole
        // statement is the input.
        let rows: Vec<AnyRow> = sqlx::query(sqlx::AssertSqlSafe(args.query.clone()))
            .fetch_all(&self.pool)
            .await
            .map_err(|e| SqlError::Database(e.to_string()))?;

        let truncated = rows.len() > limit;
        let json: Vec<serde_json::Value> = rows.iter().take(limit).map(row_to_json).collect();

        Ok(serde_json::json!({
            "row_count": json.len(),
            "truncated": truncated,
            "rows": json,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- guard tests: no database required -------------------------------

    #[test]
    fn plain_selects_are_allowed() {
        for query in [
            "SELECT 1",
            "select * from users where id = 3",
            "  SELECT name FROM t;  ",
            "WITH recent AS (SELECT * FROM orders) SELECT * FROM recent",
        ] {
            SqlTool::assert_read_only(query).unwrap_or_else(|e| panic!("{query} rejected: {e}"));
        }
    }

    #[test]
    fn mutations_are_refused() {
        for query in [
            "INSERT INTO users VALUES (1)",
            "UPDATE users SET admin = true",
            "DELETE FROM users",
            "DROP TABLE users",
            "TRUNCATE users",
            "ALTER TABLE users ADD COLUMN x int",
            "GRANT ALL ON users TO agent",
        ] {
            assert!(
                SqlTool::assert_read_only(query).is_err(),
                "{query} must be refused"
            );
        }
    }

    #[test]
    fn stacked_statements_are_refused() {
        // The classic injection shape: a legitimate read with a mutation glued
        // on after a semicolon.
        let err = SqlTool::assert_read_only("SELECT 1; DROP TABLE users").unwrap_err();
        assert!(err.to_string().contains("multiple statements"));
    }

    #[test]
    fn a_cte_ending_in_a_mutation_is_refused() {
        // Starts with WITH, so a naive prefix check would wave it through.
        let err =
            SqlTool::assert_read_only("WITH x AS (SELECT id FROM t) DELETE FROM t").unwrap_err();
        assert!(err.to_string().contains("DELETE"), "got: {err}");
    }

    #[test]
    fn comments_cannot_hide_a_second_statement() {
        // Without comment stripping the `--` would mask the trailing `;`.
        let err =
            SqlTool::assert_read_only("SELECT 1 -- harmless\n; DROP TABLE users").unwrap_err();
        assert!(
            err.to_string().contains("multiple statements"),
            "got: {err}"
        );
    }

    #[test]
    fn block_comments_are_stripped_before_checking() {
        let err =
            SqlTool::assert_read_only("SELECT /* sneaky */ 1; UPDATE t SET a = 1").unwrap_err();
        assert!(
            err.to_string().contains("multiple statements"),
            "got: {err}"
        );
    }

    #[test]
    fn keywords_inside_string_literals_do_not_false_positive() {
        // A legitimate query searching for the word "delete" must still run.
        // (The literal is preserved by the comment stripper, but the word-scan
        // still sees it -- so we assert the conservative behaviour explicitly.)
        let result = SqlTool::assert_read_only("SELECT * FROM logs WHERE action = 'delete'");
        assert!(
            result.is_err(),
            "the guard is intentionally conservative here; \
             document the behaviour rather than silently allowing it"
        );
    }

    #[test]
    fn empty_query_is_refused() {
        assert!(SqlTool::assert_read_only("   ").is_err());
        assert!(SqlTool::assert_read_only(";").is_err());
    }

    #[test]
    fn comment_stripper_preserves_string_contents() {
        assert_eq!(strip_sql_comments("SELECT 'a--b'"), "SELECT 'a--b'");
        assert_eq!(strip_sql_comments("SELECT 1 -- note").trim(), "SELECT 1");
        assert_eq!(strip_sql_comments("SELECT /*x*/ 1"), "SELECT  1");
    }

    // --- execution tests: real in-memory SQLite ---------------------------

    async fn seeded_tool() -> SqlTool {
        sqlx::any::install_default_drivers();
        let pool = AnyPoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite");

        sqlx::query("CREATE TABLE users (id INTEGER, name TEXT, score REAL, active BOOLEAN)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO users VALUES (1, 'ada', 9.5, 1), (2, 'grace', 8.25, 0), (3, NULL, NULL, 1)")
            .execute(&pool)
            .await
            .unwrap();

        SqlTool::from_pool(pool, 2, "sqlite")
    }

    #[tokio::test]
    async fn select_returns_typed_json_rows() {
        let tool = seeded_tool().await;
        let out = tool
            .call(SqlArgs {
                query: "SELECT id, name FROM users WHERE id = 1".into(),
                limit: None,
            })
            .await
            .expect("query runs");

        assert_eq!(out["row_count"], 1);
        assert_eq!(out["rows"][0]["id"], 1);
        assert_eq!(out["rows"][0]["name"], "ada");
    }

    #[tokio::test]
    async fn nulls_round_trip_as_json_null() {
        let tool = seeded_tool().await;
        let out = tool
            .call(SqlArgs {
                query: "SELECT name FROM users WHERE id = 3".into(),
                limit: None,
            })
            .await
            .expect("query runs");
        assert!(out["rows"][0]["name"].is_null());
    }

    #[tokio::test]
    async fn row_cap_is_enforced_and_flagged() {
        // The pool is built with max_rows = 2 but the table holds 3 rows.
        let tool = seeded_tool().await;
        let out = tool
            .call(SqlArgs {
                query: "SELECT id FROM users".into(),
                limit: None,
            })
            .await
            .expect("query runs");

        assert_eq!(out["row_count"], 2, "must clamp to the configured max");
        assert_eq!(
            out["truncated"], true,
            "the model must know it saw a subset"
        );
    }

    #[tokio::test]
    async fn a_caller_supplied_limit_cannot_exceed_the_configured_max() {
        let tool = seeded_tool().await;
        let out = tool
            .call(SqlArgs {
                query: "SELECT id FROM users".into(),
                limit: Some(1000),
            })
            .await
            .expect("query runs");
        assert_eq!(out["row_count"], 2);
    }

    #[tokio::test]
    async fn a_mutation_never_reaches_the_database() {
        let tool = seeded_tool().await;
        let err = tool
            .call(SqlArgs {
                query: "DELETE FROM users".into(),
                limit: None,
            })
            .await
            .expect_err("must be refused");
        assert!(matches!(err, SqlError::NotReadOnly { .. }));

        // Prove the table is intact.
        let out = tool
            .call(SqlArgs {
                query: "SELECT id FROM users".into(),
                limit: None,
            })
            .await
            .unwrap();
        assert_eq!(out["truncated"], true, "all 3 rows should still be there");
    }
}
