//! Built-in skills exposed to the model.
//!
//! Every tool is a typed implementation of rig's `PortableTool` contract, and
//! every tool that reaches outside the process carries its own policy guard
//! (host allowlist, read-only SQL, filesystem sandbox, topic allowlist). Those
//! guards are enforced in Rust and cannot be overridden by the prompt.

pub mod file;
pub mod http;
pub mod kafka;
pub mod mcp;
pub mod policy;
pub mod registry;
pub mod sql;
