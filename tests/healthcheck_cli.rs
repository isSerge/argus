//! Drives the real binary: the process exit code and stderr line are what Docker's
//! `HEALTHCHECK` consumes, so they are pinned at the process boundary, not via the
//! library seam (`src/cmd/healthcheck.rs` tests).

use tokio::{net::TcpListener, process::Command};

fn argus() -> Command {
    // stderr is the probe's line alone, whatever the developer's shell exports.
    let mut command = Command::new(env!("CARGO_BIN_EXE_argus"));
    command.env("RUST_LOG", "off").kill_on_drop(true);
    command
}

/// A loopback port with nothing listening: bound, read, released.
async fn dead_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

async fn probe(url: &str) -> std::process::Output {
    argus().arg("healthcheck").arg(url).output().await.unwrap()
}

#[tokio::test]
async fn two_xx_exits_0_with_no_stderr() {
    let mut server = mockito::Server::new_async().await;
    server.mock("GET", "/health").with_status(200).create_async().await;

    let out = probe(&format!("{}/health", server.url())).await;

    assert_eq!(out.status.code(), Some(0));
    assert!(out.stderr.is_empty(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[tokio::test]
async fn non_2xx_exits_1_with_the_status_line() {
    let mut server = mockito::Server::new_async().await;
    server.mock("GET", "/health").with_status(503).create_async().await;
    let url = format!("{}/health", server.url());

    let out = probe(&url).await;

    assert_eq!(out.status.code(), Some(1));
    assert_eq!(String::from_utf8_lossy(&out.stderr), format!("{url}: 503 Service Unavailable\n"));
}

#[tokio::test]
async fn no_answer_exits_2_with_the_transport_line() {
    let url = format!("http://127.0.0.1:{}/health", dead_port().await);

    let out = probe(&url).await;

    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.starts_with(&format!("{url}: ")), "{stderr}");
}

#[tokio::test]
async fn port_knob_steers_the_default_url() {
    let mut server = mockito::Server::new_async().await;
    let mock = server.mock("GET", "/health").with_status(200).expect(1).create_async().await;
    let port = reqwest::Url::parse(&server.url()).unwrap().port().unwrap();

    let out = argus()
        .arg("healthcheck")
        .env("ARGUS_HEALTHCHECK_PORT", port.to_string())
        .output()
        .await
        .unwrap();

    assert_eq!(out.status.code(), Some(0));
    mock.assert();
}

#[tokio::test]
async fn positional_url_wins_over_the_port_knob() {
    let mut server = mockito::Server::new_async().await;
    let mock = server.mock("GET", "/health").with_status(200).expect(1).create_async().await;
    let url = format!("{}/health", server.url());

    // The knob points at a dead port: honoured, the probe would exit 2.
    let out = argus()
        .arg("healthcheck")
        .arg(&url)
        .env("ARGUS_HEALTHCHECK_PORT", dead_port().await.to_string())
        .output()
        .await
        .unwrap();

    assert_eq!(out.status.code(), Some(0));
    mock.assert();
}
