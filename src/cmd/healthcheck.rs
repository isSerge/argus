//! Container probe: one GET, verdict in the exit code — `1` for an HTTP
//! non-2xx answer, `2` for no answer at all — so supervisors never parse stderr.

use std::{process::ExitCode, time::Duration};

use thiserror::Error;

/// Inside Docker's `HEALTHCHECK --timeout=5s`, above the server's 3 s DB probe.
const PROBE_TIMEOUT: Duration = Duration::from_secs(4);

/// Default target of the image probe. The exec-form `HEALTHCHECK` cannot expand
/// env, but the container env reaches the process: `ARGUS_HEALTHCHECK_PORT` steers it.
pub fn default_url() -> String {
    probe_url(std::env::var("ARGUS_HEALTHCHECK_PORT").ok().as_deref())
}

fn probe_url(port: Option<&str>) -> String {
    let port = port.filter(|port| !port.is_empty()).unwrap_or("8080");
    format!("http://127.0.0.1:{port}/health")
}

/// A failed probe: the stderr line and the exit code a supervisor reads.
#[derive(Debug, Error)]
#[error("{message}")]
pub struct HealthcheckError {
    message: String,
    exit_code: ExitCode,
}

impl HealthcheckError {
    /// `1` for an HTTP answer, `2` for no answer.
    pub fn exit_code(&self) -> ExitCode {
        self.exit_code
    }

    fn http(url: &str, status: reqwest::StatusCode) -> Self {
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

/// CLI entry point; the only stderr write in this module.
pub async fn run(url: String) -> ExitCode {
    match execute(url).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            err.exit_code()
        }
    }
}

/// Ok only on a 2xx answer; redirects are not followed (the probe is one GET).
pub async fn execute(url: String) -> Result<(), HealthcheckError> {
    let client = client(PROBE_TIMEOUT).map_err(|err| HealthcheckError::transport(&url, err))?;
    execute_with(&client, url).await
}

fn client(timeout: Duration) -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .build()
}

async fn execute_with(client: &reqwest::Client, url: String) -> Result<(), HealthcheckError> {
    let response =
        client.get(&url).send().await.map_err(|err| HealthcheckError::transport(&url, err))?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    Err(HealthcheckError::http(&url, status))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mockito::Server;
    use tokio::net::TcpListener;

    const DEADLINE: Duration = Duration::from_millis(300);

    #[test]
    fn default_url_targets_health_on_8080_or_the_configured_port() {
        assert_eq!(probe_url(None), "http://127.0.0.1:8080/health");
        assert_eq!(probe_url(Some("")), "http://127.0.0.1:8080/health");
        assert_eq!(probe_url(Some("9090")), "http://127.0.0.1:9090/health");
    }

    async fn probe(server: &Server, path: &str) -> Result<(), HealthcheckError> {
        let client = client(DEADLINE).expect("client");
        execute_with(&client, format!("{}{path}", server.url())).await
    }

    #[tokio::test]
    async fn two_xx_is_ok() {
        let mut server = Server::new_async().await;
        server.mock("GET", "/health").with_status(200).create_async().await;
        probe(&server, "/health").await.expect("2xx is ok");
    }

    #[tokio::test]
    async fn non_2xx_exits_1_with_status_only() {
        let mut server = Server::new_async().await;
        server.mock("GET", "/health").with_status(503).create_async().await;

        let url = format!("{}{path}", server.url(), path = "/health");
        let err = execute_with(&client(DEADLINE).expect("client"), url.clone()).await.unwrap_err();
        assert_eq!(format!("{err}"), format!("{url}: 503 Service Unavailable"));
        assert_eq!(err.exit_code(), ExitCode::from(1));
    }

    #[tokio::test]
    async fn redirects_are_not_followed() {
        let mut server = Server::new_async().await;
        server.mock("GET", "/elsewhere").with_status(200).create_async().await;
        server
            .mock("GET", "/health")
            .with_status(302)
            .with_header("location", &format!("{}/elsewhere", server.url()))
            .create_async()
            .await;

        let err = probe(&server, "/health").await.unwrap_err();
        let rendered = format!("{err}");
        assert!(rendered.contains("302 Found"), "{rendered}");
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
        let client = client(DEADLINE).unwrap();
        let err = execute_with(&client, format!("http://{addr}/health")).await.unwrap_err();
        staller.abort();
        let rendered = format!("{err}");
        assert!(rendered.contains("operation timed out"), "{rendered}");
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        assert_eq!(err.exit_code(), ExitCode::from(2));
    }
}
