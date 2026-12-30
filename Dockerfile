# ---- Chef ----
# Match rust-toolchain.toml and the Debian 13 runtime's glibc.
FROM rust:1.99.0-trixie AS chef
RUN apt-get update && apt-get install -y --no-install-recommends build-essential && rm -rf /var/lib/apt/lists/*
WORKDIR /app
# Install cargo-chef
RUN cargo install cargo-chef

# ---- Planner ----
FROM chef AS planner
WORKDIR /app
COPY . .
# Compute a lock-like file for dependencies
RUN cargo chef prepare --recipe-path recipe.json

# ---- Builder ----
FROM chef AS builder
WORKDIR /app
COPY --from=planner /app/recipe.json recipe.json
# Build dependencies - this is the caching Docker layer
RUN cargo chef cook --release --recipe-path recipe.json

# ---- Application Builder ----
FROM builder AS app_builder
WORKDIR /app
COPY . .
# Build the application binary.
ENV SQLX_OFFLINE=true
RUN cargo build --release --bin argus
RUN mkdir -p /app/data

# ---- Final Image ----
# Debian 13 matches the builder; nonroot runs as uid 65532.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
WORKDIR /app
# Copying the empty data dir seeds uid-65532 ownership into fresh named volumes.
COPY --from=app_builder --chown=65532:65532 /app/data /app/data
# Migrations are embedded at build time via sqlx::migrate!.
COPY --from=app_builder /app/target/release/argus /usr/local/bin/argus
USER 65532:65532
# The binary reads ARGUS_HEALTHCHECK_PORT; exec form does no shell expansion.
HEALTHCHECK --interval=30s --timeout=5s --start-period=5m --retries=3 CMD ["/usr/local/bin/argus", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/argus"]
