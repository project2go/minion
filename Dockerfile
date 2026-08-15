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
# edit. That matters a lot here -- librdkafka, aws-lc, and SQLite are all C
# builds measured in minutes.
# ============================================================================

ARG RUST_VERSION=1.97
ARG TARGET=x86_64-unknown-linux-musl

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
RUN cargo chef prepare --recipe-path recipe.json

# ---------------------------------------------------------------------------
# Builder: cook dependencies (cached layer), then build the binary.
# ---------------------------------------------------------------------------
FROM chef AS builder
ARG TARGET
COPY --from=planner /app/recipe.json recipe.json

# This is the expensive layer, and it is invalidated only by a dependency
# change -- editing src/ leaves it intact.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo chef cook --release --target ${TARGET} --recipe-path recipe.json

COPY Cargo.toml Cargo.lock ./
COPY src ./src
# The debug console is `include_str!`d into the binary, so it is a build input,
# not a runtime mount: the final stage has no filesystem to serve it from.
COPY assets ./assets

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --release --target ${TARGET} --bin minion \
    && cp target/${TARGET}/release/minion /app/minion \
    && strip /app/minion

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

# The filesystem sandbox root for the `file_access` tool. Mount a volume here
# if the agent needs to persist anything.
COPY --from=builder --chown=65534:65534 /sandbox /workspace
ENV MINION_TOOLS__FILE_ROOT=/workspace

# Health server; the trigger API (8080) is exposed by the compose file when used.
EXPOSE 8080 9090

ENTRYPOINT ["/minion"]
CMD ["serve", "--api"]
