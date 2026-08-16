//! The deployment manifest as a tested artifact.
//!
//! Phase 1B of `docs/optimization-plan.md`. §2.8 measured the *stack* rather
//! than the process and found it 97.5% Kafka broker: 787 MB of JVM heap in
//! front of a 3.5 MB agent, with the compose file granting the agent a 512 MB
//! limit it needs 11 MB of. None of the 402 existing tests can see any of that,
//! because none of them read the manifest.
//!
//! These tests do. They are ordinary (not `#[ignore]`d) because parsing YAML
//! costs nothing and the budget and the manifest drifting apart is exactly the
//! failure they exist to catch.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read(name: &str) -> String {
    let path = repo_root().join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()))
}

// ---------------------------------------------------------------------------
// A deliberately small YAML reader
// ---------------------------------------------------------------------------
//
// Compose files are indentation-structured and this one is ours, so a full
// YAML parser would be a dependency bought to read four keys. What is needed is
// "which services exist" and "what is under each of them", both of which are a
// question about two-space indentation levels.

/// Service name -> its block of the compose file, verbatim.
fn services(compose: &str) -> BTreeMap<String, String> {
    let mut out: BTreeMap<String, String> = BTreeMap::new();
    let mut current: Option<String> = None;
    let mut in_services = false;

    for line in compose.lines() {
        if line.starts_with('#') || line.trim().is_empty() {
            continue;
        }
        // A top-level key ends any service block.
        if !line.starts_with(' ') {
            in_services = line.starts_with("services:");
            current = None;
            continue;
        }
        if !in_services {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        if indent == 2 && line.trim_end().ends_with(':') {
            let name = line.trim().trim_end_matches(':').to_string();
            out.insert(name.clone(), String::new());
            current = Some(name);
            continue;
        }
        if let Some(name) = &current {
            let block = out.get_mut(name).expect("service block exists");
            block.push_str(line);
            block.push('\n');
        }
    }
    out
}

// ---------------------------------------------------------------------------
// F17 -- the broker leaves the default stack
// ---------------------------------------------------------------------------

/// §5: containers started by a default `up`. Today **3**; target **1**.
///
/// The postgres service goes with the broker: §2.9 established that nothing
/// internal needs either, and `sql_query` already degrades cleanly when
/// `database_url` is empty (`runtime.rs` warns and omits the tool).
#[test]
fn compose_default_up_starts_one_service() {
    let compose = read("docker-compose.yml");
    let services = services(&compose);
    let names: Vec<&str> = services.keys().map(String::as_str).collect();

    assert_eq!(
        names,
        vec!["minion"],
        "a default `docker compose up` must start exactly one container; \
         §2.8 measured the bundled stack at 808 MB against 3.5 MB of agent"
    );
}

/// The broker survives as an opt-in overlay, with a heap that does not repeat
/// the mistake: `apache/kafka`'s default is `-Xmx1G -Xms1G`, and `-Xms` equal
/// to `-Xmx` commits the whole gigabyte at startup and never returns it.
#[test]
fn the_optional_broker_overlay_caps_its_heap() {
    let overlay = read("docker-compose.broker.yml");
    let services = services(&overlay);

    assert!(
        services.contains_key("kafka"),
        "the overlay is what someone who wants a throwaway local broker uses"
    );
    let kafka = &services["kafka"];
    assert!(
        kafka.contains("KAFKA_HEAP_OPTS"),
        "the overlay must cap the JVM heap; the image default is -Xmx1G -Xms1G, \
         which measured 787 MB resident against empty topics (F17)"
    );
    assert!(
        kafka.contains("-Xmx512m") && kafka.contains("-Xms128m"),
        "heap must be -Xmx512m -Xms128m so even the opt-in path does not commit \
         a gigabyte up front; found:\n{kafka}"
    );
}

// ---------------------------------------------------------------------------
// F20 -- the deployment unit is sized for what it actually needs
// ---------------------------------------------------------------------------

/// §5: container memory limit. Today 512 MB; target **128 MB**.
///
/// The limit, not the process, is what a scheduler packs against — an 11 MB
/// process behind a 512 MB limit is packed eight to a 4 GB node.
#[test]
fn compose_memory_limit_matches_budget() {
    let compose = read("docker-compose.yml");
    let minion = &services(&compose)["minion"];

    assert!(
        minion.contains("memory: 128M"),
        "§5 budgets the container at 128M (64M request); found:\n{minion}"
    );
}

/// §5: published ports per instance. Today 2, at ~4.2 MB of `docker-proxy`
/// each — 8.4 MB against a 3.5 MB container. Target **1**.
#[test]
fn compose_publishes_one_port() {
    let compose = read("docker-compose.yml");
    let minion = &services(&compose)["minion"];

    let published = minion
        .lines()
        .filter(|line| {
            let trimmed = line.trim();
            trimmed.starts_with("- \"") && trimmed.contains(':')
        })
        .count();

    assert_eq!(
        published, 1,
        "each published port costs a ~4.2 MB docker-proxy process (§2.8); \
         health belongs on the internal network via `expose`. Found:\n{minion}"
    );
}

/// F20: a REST-only deployment must not wait on services it does not use.
#[test]
fn compose_has_no_depends_on_edges() {
    let compose = read("docker-compose.yml");
    let minion = &services(&compose)["minion"];

    assert!(
        !minion.contains("depends_on"),
        "the default deployment needs neither a broker nor a database; \
         `depends_on` makes an agent that needs neither wait for both:\n{minion}"
    );
}

/// F17: the trigger is off unless the operator turns it on and supplies a bus.
#[test]
fn compose_leaves_kafka_off_by_default() {
    let compose = read("docker-compose.yml");
    let minion = &services(&compose)["minion"];

    assert!(
        !minion.contains(r#"MINION_KAFKA__ENABLED: "true""#),
        "compose forcing the consumer on is what makes an optional capability \
         look mandatory to everyone reading the repo (F17):\n{minion}"
    );
    assert!(
        minion.contains("MINION_KAFKA__ENABLED: \"${MINION_KAFKA__ENABLED:-false}\""),
        "the default must be off *and* overridable in one line:\n{minion}"
    );
}

// ---------------------------------------------------------------------------
// Documentation is part of the deliverable (1B.10)
// ---------------------------------------------------------------------------

/// The README has to answer the two questions F17 creates: where is the broker,
/// and how do I run this without Docker at all.
#[test]
fn the_readme_documents_running_without_the_bundled_stack() {
    let readme = read("README.md").to_lowercase();

    assert!(
        readme.contains("external"),
        "1B.10: the README must explain pointing at an external bus"
    );
    assert!(
        readme.contains("--features kafka"),
        "1B.10: the README must name the cargo feature that compiles the connector in"
    );
}

/// The example config keeps the F1 density block, which is the single most
/// valuable thing an operator can copy (§5.1).
#[test]
fn the_example_config_documents_the_density_properties() {
    let example = read("minion.example.toml");

    for key in [
        "queued.max.messages.kbytes",
        "queued.min.messages",
        "fetch.message.max.bytes",
    ] {
        assert!(
            example.contains(key),
            "minion.example.toml must document `{key}`; librdkafka's default is \
             64 MB per partition and it measured 88 MB of RSS on a backlogged topic (F1)"
        );
    }
}

/// The example config is documentation people paste, so it has to be valid.
///
/// Restructuring it around the F1 density block and the F16 concurrency note
/// touched most of the file; a typo there is a bad first five minutes for
/// everyone who starts from it.
#[test]
fn the_example_config_is_valid_configuration() {
    let path = repo_root().join("minion.example.toml");
    let figment = minion::Config::figment_at(path.to_str().expect("utf-8 path"));

    // SAFETY: `Config::validate` requires an api key, which the example
    // deliberately does not carry. This test binary sets it for itself.
    unsafe { std::env::set_var("MINION_LLM__API_KEY", "sk-example-check") };

    let config = minion::Config::from_figment(figment)
        .unwrap_or_else(|e| panic!("minion.example.toml must be valid configuration: {e}"));

    assert!(
        !config.kafka.extra.is_empty(),
        "the density block must survive into the parsed config, not just the comments"
    );
    assert_eq!(
        config.kafka.extra.get("queued.max.messages.kbytes").map(String::as_str),
        Some("2048")
    );
}

/// F16: replicas are the unit of concurrency, and that sentence is worth more
/// than most of the code changes in the plan — so it has to actually be there.
#[test]
fn the_example_config_explains_that_replicas_are_the_concurrency_unit() {
    let example = read("minion.example.toml").to_lowercase();
    assert!(
        example.contains("replicas") && example.contains("concurrency"),
        "an operator who sets max_concurrent_runs = 16 against one replica gets a \
         throughput of one and no explanation (F16)"
    );
}

// ---------------------------------------------------------------------------
// The image
// ---------------------------------------------------------------------------

/// The `scratch` runtime stage and the static-linkage assertion are the two
/// things keeping the image at 19 MB with no shell in it. F18 adds a vendored
/// OpenSSL to the Kafka build, which is exactly the change that could break the
/// second one — so it is pinned here rather than trusted.
#[test]
fn the_dockerfile_still_asserts_a_fully_static_binary() {
    let dockerfile = read("Dockerfile");
    assert!(
        dockerfile.contains("FROM scratch AS runtime"),
        "the runtime stage must stay `scratch`"
    );
    assert!(
        dockerfile.contains("readelf -d /app/minion | grep -q NEEDED"),
        "the no-NEEDED assertion is the acceptance test for `ssl-vendored` (F18): \
         a dynamically linked libssl would break `scratch` at runtime instead of \
         at build time"
    );
}

/// F8's adoption criterion, made mechanical.
///
/// mimalloc is in the musl build because mallocng costs ~1.8x the CPU per run.
/// Its *default* is to eagerly commit arenas, which measured **7 MB of
/// anonymous memory per idle instance** on this image — 9,372 kB of RssAnon
/// against 2,304 kB with eager commit off. Anonymous memory is the quantity
/// that bounds density (§7), so that default undoes most of what the density
/// work bought, and F8 says to adopt the allocator only if CPU improves *and*
/// RSS does not regress.
///
/// It has to be an environment variable: a `#[global_allocator]` initialises on
/// the first allocation, which happens before `main` could set an option.
#[test]
fn the_image_does_not_let_mimalloc_commit_its_arenas_eagerly() {
    let dockerfile = read("Dockerfile");
    assert!(
        dockerfile.contains("MIMALLOC_ARENA_EAGER_COMMIT=0"),
        "without this the image idles at ~9.4 MB of RssAnon instead of ~2.3 MB, \
         which is 7 MB per instance of the density F1 and F17 exist to buy back"
    );
}

fn exists(name: &str) -> bool {
    Path::new(&repo_root().join(name)).exists()
}

#[test]
fn the_broker_overlay_file_exists() {
    assert!(
        exists("docker-compose.broker.yml"),
        "F17 moves the broker to an opt-in overlay rather than deleting the option"
    );
}
