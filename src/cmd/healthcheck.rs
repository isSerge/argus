//! Container probe: one GET, verdict in the exit code — `1` for an HTTP
//! non-2xx answer, `2` for no answer at all, `3` for a bad `ARGUS_HEALTHCHECK_PORT`
//! (nothing was sent) — so supervisors never parse stderr.

use std::{process::ExitCode, time::Duration};

use reqwest::StatusCode;
use thiserror::Error;

/// Inside Docker's `HEALTHCHECK --timeout=5s`, above the server's 3 s DB probe.
const PROBE_TIMEOUT: Duration = Duration::from_secs(4);

/// Liveness, not readiness: `HEALTHCHECK` is a restart signal, and `ready`
/// (`crates/argus-api/src/http_server/health.rs`) answers 503 before the first block
/// and on an idle chain — states a restart cannot heal. Readiness gates pass that URL.
const DEFAULT_PATH: &str = "/health";

/// A failed probe: the stderr line and the exit code a supervisor reads.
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

    /// Keeps the whole source chain — the one line Docker's health log stores.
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

/// The exec-form `HEALTHCHECK` cannot expand env, but the container env reaches the
/// process: `ARGUS_HEALTHCHECK_PORT` steers the default. Empty means 8080; anything
/// else must be a port — a typo is loud, never a fallback.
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

/// CLI entry point; the only stderr write in this module.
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

/// Ok only on a 2xx answer; redirects are not followed (the probe is one GET).
pub async fn execute(url: String) -> Result<(), HealthcheckError> {
    execute_with_timeout(url, PROBE_TIMEOUT).await
}

/// Sole `client()` call site; the tests below shorten the deadline through this parameter.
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
        // Followed, the redirect would land here and read as healthy.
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
        // Holds every connection open without answering.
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
        // The OS connect producer (reqwest → hyper-util → OS), not the reqwest timer.
        // Released port: the OS refuses connects on it.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/health", listener.local_addr().unwrap());
        drop(listener);

        let err = execute_with_timeout(url.clone(), DEADLINE).await.unwrap_err();

        let rendered = format!("{err}");
        assert_eq!(err.exit_code(), ExitCode::from(2));
        assert!(rendered.starts_with(&format!("{url}: ")), "{rendered}");
        // `without_url()`: the URL appears only in the prefix, never again from the chain.
        assert_eq!(rendered.matches(url.as_str()).count(), 1, "{rendered}");
        assert!(rendered.contains("tcp connect error"), "{rendered}");
    }
}
