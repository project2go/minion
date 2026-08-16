//! Shared fixtures for the integration tests.
//!
//! Declared as a module rather than a separate crate so each test binary
//! compiles only what it uses; `#![allow(dead_code)]` inside the fixtures keeps
//! that from being a warning.

pub mod fake_provider;
