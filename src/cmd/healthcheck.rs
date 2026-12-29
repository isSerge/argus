//! Container probe: one GET, verdict in the exit code — `1` HTTP non-2xx, `2` no answer,
//! `3` bad `ARGUS_HEALTHCHECK_PORT` (nothing sent) — supervisors never parse stderr.
//! `2` is also clap's usage-error code and the code for an unparseable URL argument.

use std::{process::ExitCode, time::Duration};

use argus_api::http_server::DB_PROBE_TIMEOUT;
use reqwest::StatusCode;
use thiserror::Error;

const PROBE_TIMEOUT: Duration = Duration::from_secs(4);

// Hung DB must answer 503 before the client gives up (else exit 2 masks it); Docker kills the probe at 5 s.
const _: () = assert!(DB_PROBE_TIMEOUT.as_secs() < PROBE_TIMEOUT.as_secs());
const _: () = assert!(PROBE_TIMEOUT.as_secs() < 5);

/// Liveness, not readiness: `HEALTHCHECK` is a restart signal and `health::ready` is 503
/// before the first block and on an idle chain — states a restart cannot heal.
const DEFAULT_PATH: &str = "/health";

/// Stderr line + exit code.
#[derive(Debug, Error)]
#[error("{message}")]
pub struct HealthcheckError {
    message: String,
    exit_code: ExitCode,
}

impl HealthcheckError {
    /// `3` nothing sent, `1` answered, `2` no answer.
    pub fn exit_code(&self) -> ExitCode {
        self.exit_code
    }

    fn config(message: String) -> Self {
        Self { message, exit_code: ExitCode::from(3) }
    }

    fn http(url: &str, status: StatusCode) -> Self {
        Self { message: format!("{url}: {status}"), exit_code: ExitCode::from(1) }
    }

    /// Whole source chain: Docker's health log stores one line.
    fn transport(url: &str, err: reqwest::Error) -> Self {
        let err = err.without_url();
        let chain =
            std::iter::successors(Some(&err as &(dyn std::error::Error + 'static)), |e| e.source())
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(": ");
        Self { message: format!("{url}: {chain}"), exit_code: ExitCode::from(2) }
    }
}

/// The argument as given, else the knob-driven default.
fn target(url: Option<String>) -> Result<String, HealthcheckError> {
    match url {
        Some(url) => Ok(url),
        None => probe_url(std::env::var("ARGUS_HEALTHCHECK_PORT").ok().as_deref()),
    }
}

/// Exec-form `HEALTHCHECK` cannot expand env, so the binary reads the knob.
fn probe_url(port: Option<&str>) -> Result<String, HealthcheckError> {
    let port = match port.filter(|port| !port.is_empty()) {
        None => 8080,
        Some(raw) => raw.parse::<std::num::NonZeroU16>().map(|port| port.get()).map_err(|_| {
            HealthcheckError::config(format!(
                "ARGUS_HEALTHCHECK_PORT={raw:?} is not a port (1-65535)"
            ))
        })?,
    };
    Ok(format!("http://127.0.0.1:{port}{DEFAULT_PATH}"))
}

/// CLI entry point.
pub async fn run(url: Option<String>) -> ExitCode {
    let verdict = match target(url) {
        Ok(url) => execute(url).await,
        Err(err) => Err(err),
    };
    match verdict {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            err.exit_code()
        }
    }
}

/// Ok only on 2xx.
pub async fn execute(url: String) -> Result<(), HealthcheckError> {
    execute_with_timeout(url, PROBE_TIMEOUT).await
}

/// The only `client()` call site; tests vary the deadline only.
async fn execute_with_timeout(url: String, timeout: Duration) -> Result<(), HealthcheckError> {
    let client = client(timeout).map_err(|err| HealthcheckError::transport(&url, err))?;
    let response =
        client.get(&url).send().await.map_err(|err| HealthcheckError::transport(&url, err))?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    Err(HealthcheckError::http(&url, status))
}

fn client(timeout: Duration) -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use mockito::Server;
    use tokio::net::TcpListener;

    const DEADLINE: Duration = Duration::from_millis(300);

    #[test]
    fn default_url_targets_health_on_8080_or_the_configured_port() {
        assert_eq!(probe_url(None).unwrap(), "http://127.0.0.1:8080/health");
        assert_eq!(probe_url(Some("")).unwrap(), "http://127.0.0.1:8080/health");
        assert_eq!(probe_url(Some("9090")).unwrap(), "http://127.0.0.1:9090/health");
    }

    #[test]
    fn a_knob_that_is_not_a_port_is_a_config_error() {
        for raw in ["8080@some.host", "abc", "0", "65536"] {
            let err = probe_url(Some(raw)).unwrap_err();
            assert_eq!(
                format!("{err}"),
                format!("ARGUS_HEALTHCHECK_PORT={raw:?} is not a port (1-65535)")
            );
            assert_eq!(err.exit_code(), ExitCode::from(3));
        }
    }

    #[tokio::test]
    async fn execute_is_ok_on_2xx() {
        let mut server = Server::new_async().await;
        server.mock("GET", "/health").with_status(200).create_async().await;

        execute(format!("{}/health", server.url())).await.expect("2xx is ok");
    }

    #[tokio::test]
    async fn non_2xx_exits_1_with_status_only() {
        let mut server = Server::new_async().await;
        server.mock("GET", "/health").with_status(503).create_async().await;

        let url = format!("{}/health", server.url());
        let err = execute_with_timeout(url.clone(), DEADLINE).await.unwrap_err();
        assert_eq!(format!("{err}"), format!("{url}: 503 Service Unavailable"));
        assert_eq!(err.exit_code(), ExitCode::from(1));
    }

    #[tokio::test]
    async fn redirects_are_not_followed() {
        let mut server = Server::new_async().await;
        // A followed redirect would land here and read as healthy.
        server.mock("GET", "/elsewhere").with_status(200).create_async().await;
        server
            .mock("GET", "/health")
            .with_status(302)
            .with_header("location", &format!("{}/elsewhere", server.url()))
            .create_async()
            .await;

        let url = format!("{}/health", server.url());
        let err = execute_with_timeout(url.clone(), DEADLINE).await.unwrap_err();
        assert_eq!(format!("{err}"), format!("{url}: 302 Found"));
        assert_eq!(err.exit_code(), ExitCode::from(1));
    }

    #[tokio::test]
    async fn stalled_server_exits_2_at_the_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let staller = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });

        let started = std::time::Instant::now();
        let err =
            execute_with_timeout(format!("http://{addr}/health"), DEADLINE).await.unwrap_err();
        staller.abort();

        let rendered = format!("{err}");
        assert!(rendered.contains("operation timed out"), "{rendered}");
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        assert_eq!(err.exit_code(), ExitCode::from(2));
    }

    #[tokio::test]
    async fn refused_connection_exits_2_with_the_url_once_and_the_os_chain() {
        // OS connect producer, not the reqwest timer (the stalled test).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/health", listener.local_addr().unwrap());
        drop(listener);

        let err = execute_with_timeout(url.clone(), DEADLINE).await.unwrap_err();

        let rendered = format!("{err}");
        assert_eq!(err.exit_code(), ExitCode::from(2));
        assert!(rendered.starts_with(&format!("{url}: ")), "{rendered}");
        // `without_url()`: no second URL from the chain.
        assert_eq!(rendered.matches(url.as_str()).count(), 1, "{rendered}");
        assert!(rendered.contains("tcp connect error"), "{rendered}");
    }
}
