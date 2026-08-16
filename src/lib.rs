//! Minion -- a headless, agentic tool-calling runtime.
//!
//! The crate is deliberately split so that the *decision* layer (the ReAct
//! loop) never depends on the *transport* layer (Kafka/HTTP/cron). The loop
//! talks to a [`llm::engine::Brain`] and a [`tools::registry::ToolRegistry`],
//! both of which are traits -- which is what makes the whole agent unit
//! testable with no provider, no broker, and no database.

pub mod config;
pub mod control;
pub mod error;
pub mod id;
pub mod llm;
pub mod monitor;
pub mod runtime;
pub mod skills;
pub mod team;
pub mod tools;
pub mod triggers;
pub mod worker;

/// Install the process-wide TLS crypto backend, once.
///
/// # Why this exists in the library and not only in `main`
///
/// F6 unified the dependency graph on a single crypto backend by depending on
/// `reqwest/rustls-no-provider`, which brings the rustls stack **without**
/// choosing one. The consequence is a runtime requirement: a `reqwest::Client`
/// built before a `CryptoProvider` is installed **panics**, with a message no
/// type checker can predict.
///
/// `main()` installs one, which is enough for the binary and not enough for
/// anything else. Every unit test that builds an `AppState`, every integration
/// test, every benchmark, and any downstream user of this crate as a library
/// constructs clients without going through `main`. Discovering that as 82
/// simultaneous panics is how this function came to be here: the library owns
/// the requirement, so the library satisfies it.
///
/// Idempotent and cheap — a `Once` guarding an install whose second call is an
/// `Err` meaning "already done", not a fault.
pub fn install_crypto_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // `Err` here means another provider is already installed, which is a
        // legitimate choice by whoever embeds this crate.
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

pub use config::Config;
pub use error::{MinionError, Result};
pub use id::InstanceId;
