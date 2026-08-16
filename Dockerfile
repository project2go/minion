# syntax=docker/dockerfile:1.7
# ============================================================================
# Minion -- multi-stage build producing a fully static binary on `scratch`.
#
# Layout:
#   chef    -> shared base with the toolchain and native build deps
#   planner -> computes the dependency recipe (cargo-chef)
#   builder -> builds deps from the recipe (cached), then the app
#   runtime -> `scratch` + the static binary and nothing else
#
# The cargo-chef split is what makes iteration fast: dependencies only
# recompile when Cargo.toml/Cargo.lock actually change, not on every source
# edit. That matters here because the remaining C builds are slow: librdkafka
# (with a vendored OpenSSL, so a secured external broker is reachable) and
# SQLite. `aws-lc-sys` used to be a third -- F6 removed it by unifying the
# graph on one crypto backend, `ring`, instead of linking two.
# ============================================================================

ARG RUST_VERSION=1.97
ARG TARGET=x86_64-unknown-linux-musl

# Cargo features compiled into the shipped binary.
#
# `kafka` is off by default in Cargo.toml (F19) because nothing internal needs
# it -- the job queue is an in-process channel and the concurrency bound is an
# in-process semaphore, so the connector is an edge capability most deployments
# never enable. The *image* ships it anyway, because an image is built once and
# run by people whose bus you cannot know about, and the trigger is still off
# unless configuration turns it on.
#
# Build a smaller, faster-to-compile image with:
#     docker build --build-arg FEATURES="" .
# librdkafka is one of the two large C builds in this Dockerfile, so that is a
# meaningful saving if you know you will never point this at a broker.
ARG FEATURES=kafka

# ---------------------------------------------------------------------------
# Base: toolchain + the C dependencies our crates compile from source.
# ---------------------------------------------------------------------------
FROM rust:${RUST_VERSION}-alpine AS chef
ARG TARGET
RUN apk add --no-cache \
        build-base \
        cmake \
        bash \
        make \
        perl \
        pkgconfig \
        zlib-dev \
        zlib-static \
        clang-dev \
        llvm-dev \
        linux-headers \
        python3 \
        git \
    && rustup target add ${TARGET} \
    && cargo install cargo-chef --locked --version ^0.1
WORKDIR /app

# musl is static by default, but be explicit: the runtime stage is `scratch`,
# so a single dynamic reference would produce a container that cannot start.
ENV RUSTFLAGS="-C target-feature=+crt-static"
# rdkafka-sys/libz-sys/libsqlite3-sys all shell out to cc; point them at musl.
ENV CC=gcc
ENV TARGET_CC=gcc

# ---------------------------------------------------------------------------
# Planner: capture the dependency graph only.
# ---------------------------------------------------------------------------
FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# `[[bench]]` declares `benches/agent.rs`, and cargo validates that a declared
# target's path exists before it will parse the manifest at all -- so the
# benchmark sources are a build input here even though nothing in the image
# runs them.
COPY benches ./benches
RUN cargo chef prepare --recipe-path recipe.json

# ---------------------------------------------------------------------------
# Builder: cook dependencies (cached layer), then build the binary.
# ---------------------------------------------------------------------------
FROM chef AS builder
ARG TARGET
ARG FEATURES
COPY --from=planner /app/recipe.json recipe.json

# This is the expensive layer, and it is invalidated only by a dependency
# change -- editing src/ leaves it intact.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo chef cook --release --target ${TARGET} --features ${FEATURES} --recipe-path recipe.json

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY benches ./benches
# The debug console is `include_str!`d into the binary, so it is a build input,
# not a runtime mount: the final stage has no filesystem to serve it from.
COPY assets ./assets
# The example skill library. Unlike the console it is *not* compiled in: skills
# are operator content, so they ship as files an operator can override with a
# volume mount at /skills.
COPY skills ./skills

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --release --target ${TARGET} --features ${FEATURES} --bin minion \
    && cp target/${TARGET}/release/minion /app/minion

# NOTE: no `strip` here. `[profile.release]` sets `strip = "debuginfo"`, which
# drops the debug info and *keeps* the symbol table -- a few hundred KB that
# make the shipped binary profilable with `perf`. Every CPU figure in
# docs/optimization-plan.md is whole-process rather than attributed to a
# function precisely because the old fully-stripped binary could not be.

# Fail the build rather than ship a container that cannot start: `scratch` has
# no dynamic loader, so any shared-library dependency is fatal at runtime
# rather than at build time.
#
# The check deliberately reads the ELF dynamic section instead of using `ldd`.
# Rust's musl target emits a *static-pie* binary, and busybox `ldd` reports the
# musl loader for those even though they are fully self-contained -- a false
# positive that would fail an otherwise correct build. Absence of `NEEDED`
# entries is the real question.
RUN if readelf -d /app/minion | grep -q NEEDED; then \
        echo "FATAL: binary has dynamic dependencies:"; \
        readelf -d /app/minion | grep NEEDED; \
        exit 1; \
    fi \
 && echo "verified static: $(file -b /app/minion)"

# The `file_access` sandbox root must already exist and be writable by the
# runtime user: `scratch` has no shell, so the container cannot create it, and
# a missing root would degrade the file tool on every start.
RUN mkdir -p /sandbox

# ---------------------------------------------------------------------------
# Runtime: nothing but the binary.
#
# No shell, no package manager, no libc -- the attack surface is the binary
# itself. Note that `scratch` also has no CA bundle, so TLS roots are copied
# in explicitly below.
# ---------------------------------------------------------------------------
FROM scratch AS runtime

# TLS roots for outbound HTTPS (LLM providers, HTTP tool, MCP servers).
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

# Run unprivileged. Numeric because there is no /etc/passwd to resolve a name.
COPY --from=builder /etc/passwd /etc/passwd
USER 65534:65534

COPY --from=builder /app/minion /minion

# mimalloc, sized for density rather than for a benchmark.
#
# F8 replaces musl's `mallocng` with mimalloc because mallocng costs ~1.8x the
# CPU per run on this workload. mimalloc's default is to **eagerly commit** its
# arenas, and measured on this image that costs **7 MB of anonymous memory per
# instance at idle** -- 9,372 kB of RssAnon against 2,304 kB with eager commit
# off, for a process that is doing nothing.
#
# That trade is backwards for this project. §7 of docs/optimization-plan.md is
# explicit that anonymous memory is what bounds how many instances fit on a
# node, and F8 itself says to adopt the allocator "only if CPU improves *and*
# RSS does not regress". Committing lazily keeps mimalloc's allocation
# throughput and gives back nearly all of the memory: the arena is still
# reserved, it is simply not touched until something needs it.
#
# Set here rather than in code because a global allocator initialises on the
# first allocation, which happens before `main` can set anything.
ENV MIMALLOC_ARENA_EAGER_COMMIT=0

# The filesystem sandbox root for the `file_access` tool. Mount a volume here
# if the agent needs to persist anything.
COPY --from=builder --chown=65534:65534 /sandbox /workspace
ENV MINION_TOOLS__FILE_ROOT=/workspace

# The skill library. `skills.dirs` defaults to `./skills`, and the container's
# working directory is `/`, so these are found with no configuration. Mount
# your own directory here to replace them.
COPY --from=builder /app/skills /skills

# Health server; the trigger API (8080) is exposed by the compose file when used.
EXPOSE 8080 9090

ENTRYPOINT ["/minion"]
CMD ["serve", "--api"]
