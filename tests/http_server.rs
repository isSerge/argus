// Integration test root for http_server tests.
// Submodules live under `tests/http_server/` directory.

#[path = "http_server/helpers.rs"]
mod helpers;

#[path = "http_server/monitors.rs"]
mod monitors;

#[path = "http_server/actions.rs"]
mod actions;

#[path = "http_server/abis.rs"]
mod abis;

#[path = "http_server/status.rs"]
mod status;

#[path = "http_server/config_signal.rs"]
mod config_signal;

#[path = "http_server/health.rs"]
mod health;

#[path = "http_server/shutdown.rs"]
mod shutdown;

#[path = "http_server/supervisor.rs"]
mod supervisor;
