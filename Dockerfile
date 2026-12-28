# ---- Chef ----
# Toolchain pinned to 1.99.0, exact match to rust-toolchain.toml
FROM rust:1.99.0-trixie AS chef
RUN apt-get update && apt-get install -y --no-install-recommends build-essential && rm -rf /var/lib/apt/lists/*
WORKDIR /app
RUN cargo install cargo-chef

# ---- Planner ----
FROM chef AS planner
WORKDIR /app
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

# ---- Builder ----
FROM chef AS builder
WORKDIR /app
COPY --from=planner /app/recipe.json recipe.json
ARG FEATURES=nats
RUN cargo chef cook --release --recipe-path recipe.json --features "${FEATURES}"

# ---- Application Builder ----
FROM builder AS app_builder
WORKDIR /app
COPY . .
ENV SQLX_OFFLINE=true
RUN cargo build --release --bin argus --features "${FEATURES}"
# The one writable path in the final image; `--chown` on COPY needs it to exist here.
RUN mkdir /app/data

# ---- Final Image ----
# glibc + CA certificates, no shell; same Debian release as the builder so the libc matches.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
WORKDIR /app
COPY --from=app_builder --chown=nonroot:nonroot /app/data /app/data
COPY --from=app_builder /app/target/release/argus /usr/local/bin/
HEALTHCHECK --interval=30s --timeout=5s --start-period=5m --retries=3 CMD ["/usr/local/bin/argus", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/argus"]
