# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Opt-in Cargo features `kafka`, `rabbitmq`, and `nats`: broker clients are no longer built into the default binary.
- Opt-in broker feature-flag notes in `README.md` and the docs (installation and `actions.yaml` guides), plus release docs (`CHANGELOG.md`, `RELEASING.md`).
- Stateful `/health` and `/ready` HTTP probes and a container `HEALTHCHECK` (#264).
- `${VAR}` environment variable interpolation for RPC URLs in `app.yaml` and example configs (#252, #253).
- Transaction type exposed in the Rhai monitor context (#250).
- `argus healthcheck [URL]` container probe: one GET (default `http://127.0.0.1:8080/health`, port from `ARGUS_HEALTHCHECK_PORT` with empty falling back to 8080; 4 s timeout, proxies and redirects ignored); exits `1` with the status, `2` with the transport error chain.

### Changed

- `[profile.release]` now enables LTO, symbol stripping, and `codegen-units = 1`, producing smaller, faster release binaries.
- Rust toolchain pinned to `1.99.0` via `rust-toolchain.toml` (with `rustfmt` and `clippy` components), aligned across CI and the Dockerfile.
- Monitor write endpoints return `2xx` for a persisted change instead of `500` when the supervisor has stopped; monitor and action writes log the lost reload (`warn`), including writes that finish while the supervisor is shutting down.
- `shutdown_timeout` now also bounds the final state flush, which gets at least a quarter of it; before, the flush was unbounded after an immediate abort. Raise it if you sized it for a slow outbox drain.
- Match payloads carry `decoded_call` whenever the calldata decodes against an address-linked or global ABI, regardless of the matching monitor; previously it depended on monitor evaluation order (wire-additive).
- Container image is built on `gcr.io/distroless/cc-debian13:nonroot`, digest-pinned (Dependabot moves the digest) — no shell or package manager, runs as uid 65532. `docker-compose.yml` persists `/app/data` in the named volume `argus_data`; a `./data` bind mount is available as a commented alternative.
- Image `HEALTHCHECK` runs `argus healthcheck` against `/health` (was `curl`); `ARGUS_HEALTHCHECK_PORT` still moves it, and `docker-compose.yml` inherits the image's probe. `/ready` stays available to orchestrator readiness gates as `argus healthcheck http://127.0.0.1:8080/ready`.
- Image is built with the `nats` feature and no longer ships `migrations/` (embedded at compile time).
- Published images carry SLSA provenance and SBOM attestations, `org.opencontainers.image.*` labels, and a keyless cosign signature covering the merged multi-arch index digest (per-platform manifest digests are outside the signature scope); consumer tags are minted only after that digest is verified. The `sha-<short>` tag is now minted for non-tag publications only. Pull requests build and smoke-test the image without publishing.
- TLS is rustls end to end (`omnihook` ≥ 0.1.3 drops `native-tls` too): the binary no longer links OpenSSL and the build stage no longer installs it; CI asserts `openssl-sys` stays out of `Cargo.lock` (every feature and platform graph).
- `reqwest` trusts the system root store again (`rustls-tls-native-roots`, the policy the NATS and RPC clients already use), and enables `http2`, `charset` and `system-proxy` in argus's own feature list instead of inheriting them from `omnihook`.

### Fixed

- Free-tier-safe defaults for `RpcRetryConfig` (#266).
- Removed public fallback `rpc_urls` from example configs (#265).
- Aggregated alerts whose outbox enqueue fails are restored to their windows and retried on the next dispatcher tick, instead of being persisted empty and lost (#275).
- Decoded log and call parameters share one JSON converter; `log.params.*` integers are now always decimal strings (previously values up to `i64::MAX` were JSON numbers), matching `decoded_call.params.*` and the documented template contract.
- In-flight HTTP requests are drained and supervised tasks joined within `shutdown_timeout` on `SIGTERM`/`SIGINT` or a task failure, instead of being cut (#256). `shutdown_timeout` now bounds waiting for the whole shutdown — drain plus cleanup — and the drain may use up to three quarters of it.
- Deleting an ABI referenced by a monitor now yields `409` even when the monitor is created concurrently with the delete: the in-use verdict comes from the `monitors.abi_name` foreign-key constraint instead of a check-then-delete, which could answer `500`.
- Creating or updating a monitor whose ABI no longer exists answers `422` naming the ABI instead of `500`.

[Unreleased]: https://github.com/isSerge/argus/commits/main
