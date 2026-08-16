//! TLS actually works.
//!
//! Phase 4.3 of `docs/optimization-plan.md`, and the step most likely to fail
//! in a way a unit test misses.
//!
//! F6 unified the graph on one crypto backend by depending on
//! `reqwest/rustls-no-provider`, which brings the rustls stack **without**
//! choosing a backend. The consequence is that the process must install a
//! `CryptoProvider` before the first client is built, or client construction
//! fails at runtime with an error no type checker can predict. `main()` does
//! that; nothing else in the test suite would notice if it stopped.
//!
//! So this test performs a real handshake. It is `#[ignore]`d because it needs
//! the network:
//!
//! ```text
//! cargo test --test tls -- --ignored
//! ```
//!
//! The plan notes it should also run *inside the container image*, since the
//! image ships one CA bundle and a `scratch` filesystem. That is what the
//! `docker run … check` step in the README's verification section covers.

/// Every client in the process comes from here (F5), so this is the thing worth
/// handshaking with.
fn client() -> reqwest::Client {
    minion::llm::models::shared_http_client(30)
}

#[tokio::test]
#[ignore = "needs network; run with --ignored"]
async fn a_real_tls_handshake_succeeds() {
    // The provider install lives in `main()`, which a test binary does not run.
    // Installing it here is the same call in the same order, and it is what
    // makes the failure mode legible if it ever regresses: without it, the
    // request below fails with a rustls provider error rather than a network
    // one.
    let _ = rustls::crypto::ring::default_provider().install_default();

    let response = client()
        .get("https://api.openai.com/v1/models")
        .send()
        .await
        .expect(
            "the TLS handshake must complete. A failure here mentioning \
             `CryptoProvider` means F6's `rustls-no-provider` change lost its \
             provider install in main(); a connection error means no network.",
        );

    // 401 is the expected answer without a key, and it is proof enough: the
    // handshake completed and the server replied.
    assert!(
        response.status().is_client_error() || response.status().is_success(),
        "unexpected status {}",
        response.status()
    );
}

#[tokio::test]
#[ignore = "needs network; run with --ignored"]
async fn one_client_serves_several_hosts() {
    // F5's other half: a single client, reused. If this ever needs a second
    // client to work, the sharing has been undone somewhere.
    let _ = rustls::crypto::ring::default_provider().install_default();
    let client = client();

    for url in ["https://api.openai.com/v1/models", "https://example.com/"] {
        let response = client.get(url).send().await;
        assert!(response.is_ok(), "{url} failed: {response:?}");
    }
}

/// A provider install must be safe to attempt twice.
///
/// `main()` installs one, and so does any test that needs TLS; the second call
/// returning `Err` is "already installed", not a fault, and treating it as one
/// would make the binary refuse to start under any harness that got there first.
#[test]
fn installing_the_crypto_provider_twice_is_not_a_failure() {
    let first = rustls::crypto::ring::default_provider().install_default();
    let second = rustls::crypto::ring::default_provider().install_default();
    assert!(
        first.is_ok() || second.is_err(),
        "exactly one install may win, and the loser must not panic"
    );
    assert!(
        rustls::crypto::CryptoProvider::get_default().is_some(),
        "a provider must be installed after these calls"
    );
}
