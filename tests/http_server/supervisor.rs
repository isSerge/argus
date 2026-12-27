use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use argus::{
    context::AppMetrics,
    supervisor::{ShutdownReason, Supervisor},
};
use argus_abi::AbiService;
use argus_core::{
    config::{AppConfig, RhaiConfig, ServerConfig},
    models::{NetworkId, action::ActionConfig},
    persistence::AppRepository,
    providers::traits::{DataSourceError, MockDataSource},
};
use argus_dispatch::ActionDispatcher;
use argus_engine::{
    alert_manager::AlertManager,
    filtering::{FilteringEngine, RhaiFilteringEngine},
};
use argus_monitor::{MonitorManager, test_utils::create_monitor_validator};
use argus_rhai::RhaiCompiler;
use argus_store::SqliteStateRepository;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

use crate::helpers::*;

const MONITOR_BODY: &str = r#"{"name":"Shutdown Monitor","network":"testnet","address":null,"abi_name":null,"filter_script":"true","actions":[]}"#;
const DEADLINE: Duration = Duration::from_secs(5);
const DRAIN_WINDOW: Duration = Duration::from_secs(1);

/// Serializes tests that deliver process-wide signals and bind-and-release their port.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A running supervisor with one write parked in its HTTP server (`100 Continue` seen, body withheld).
struct ParkedWrite {
    repo: Arc<SqliteStateRepository>,
    address: SocketAddr,
    stream: TcpStream,
    /// Task-failure trigger: the ingestor panics on its next poll.
    fail: Arc<AtomicBool>,
    run: JoinHandle<ShutdownReason>,
}

async fn parked_write(shutdown_timeout: Duration) -> ParkedWrite {
    let repo = create_test_repo().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    drop(listener);
    // The server rebinds this port; a process stealing it surfaces as `connect`'s timeout.
    let config = AppConfig {
        server: ServerConfig {
            listen_address: address.to_string(),
            api_key: Some("test-key".to_string()),
            ..Default::default()
        },
        // The derived `Default` carries zeros `run` cannot start with (`channel(0)`, `interval(ZERO)`).
        polling_interval_ms: Duration::from_millis(50),
        block_chunk_size: 100,
        notification_channel_capacity: 1024,
        aggregation_check_interval_secs: Duration::from_secs(5),
        shutdown_timeout,
        ..Default::default()
    };

    // The first poll after `fail` is set panics: a critical task failure.
    let fail = Arc::new(AtomicBool::new(false));
    let mut data_source = MockDataSource::new();
    {
        let fail = Arc::clone(&fail);
        data_source.expect_get_current_block_number().returning(move || {
            assert!(!fail.swap(false, Ordering::SeqCst), "simulated task failure");
            Err(DataSourceError::BlockNotFound(0))
        });
    }

    let actions: Arc<HashMap<String, ActionConfig>> = Arc::new(HashMap::new());
    let http_base_config = config.http_base_config.clone();
    let abi_service = Arc::new(AbiService::new());
    let rhai_config = RhaiConfig::default();
    let monitor_manager = Arc::new(MonitorManager::new(
        Vec::new(),
        Arc::new(RhaiCompiler::new(rhai_config.clone())),
        abi_service.clone(),
    ));
    let filtering: Arc<dyn FilteringEngine> =
        Arc::new(RhaiFilteringEngine::new(abi_service, rhai_config, monitor_manager.clone()));
    let supervisor = Supervisor::new(
        config,
        Arc::clone(&repo),
        AppMetrics::default(),
        Box::new(data_source),
        filtering,
        Arc::new(
            AlertManager::new(Arc::clone(&repo), Arc::clone(&actions))
                .await
                .expect("alert manager"),
        ),
        monitor_manager,
        Arc::new(create_monitor_validator(&[], None).await),
        Arc::new(ActionDispatcher::new(actions, http_base_config).await.expect("dispatcher")),
    );
    let run = tokio::spawn(supervisor.run());

    // Hyper answers `100 Continue` only once the handler polls the body; the withheld body parks it.
    let mut stream = connect(address).await;
    let head = format!(
        "POST /monitors HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer test-key\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nExpect: 100-continue\r\n\r\n",
        MONITOR_BODY.len()
    );
    stream.write_all(head.as_bytes()).await.expect("send request head");
    let interim = tokio::time::timeout(DEADLINE, read_head(&mut stream))
        .await
        .expect("100 Continue within the deadline");
    assert!(interim.starts_with("HTTP/1.1 100 Continue"), "{interim}");

    ParkedWrite { repo, address, stream, fail, run }
}

/// The listener closes while the request is parked, `run` keeps draining, and the released write
/// is answered and persisted before `run` returns.
async fn assert_drained(
    ParkedWrite { repo, address, mut stream, mut run, .. }: ParkedWrite,
    expected: ShutdownReason,
) {
    wait_until_refusing(address).await;
    assert!(
        tokio::time::timeout(DRAIN_WINDOW, &mut run).await.is_err(),
        "run must wait for the in-flight request"
    );

    stream.write_all(MONITOR_BODY.as_bytes()).await.expect("send body");
    let final_head = tokio::time::timeout(DEADLINE, read_head(&mut stream))
        .await
        .expect("response within the deadline");
    assert!(final_head.starts_with("HTTP/1.1 201 Created"), "{final_head}");

    let reason = tokio::time::timeout(DEADLINE, run)
        .await
        .expect("run must return once drained")
        .expect("run task panicked");
    assert_eq!(reason, expected);
    let monitors = repo.get_monitors(&NetworkId::default()).await.expect("monitors");
    assert_eq!(
        monitors.iter().map(|monitor| monitor.name.as_str()).collect::<Vec<_>>(),
        ["Shutdown Monitor"]
    );
}

/// A task failure while a write is in flight must not return from `run` before the write is
/// answered and persisted.
#[tokio::test]
async fn task_failure_answers_in_flight_writes_before_returning() {
    let _serial = SERIAL.lock().await;
    let parked = parked_write(Duration::from_secs(30)).await;
    parked.fail.store(true, Ordering::SeqCst);
    assert_drained(parked, ShutdownReason::TaskFailed("block ingestor")).await;
}

/// `raise` is safe only once `run` polled `shutdown_signal` (before the `100 Continue`); the signal
/// is process-wide, so `SERIAL` holds other supervisors down.
async fn signal_answers_in_flight_writes_before_returning(signal: libc::c_int) {
    let _serial = SERIAL.lock().await;
    let parked = parked_write(Duration::from_secs(30)).await;
    // SAFETY: the supervisor's registered handler takes the signal, like `kill`.
    assert_eq!(unsafe { libc::raise(signal) }, 0);
    assert_drained(parked, ShutdownReason::Signal).await;
}

/// `docker stop`'s path: SIGTERM while a write is in flight.
#[tokio::test]
async fn sigterm_answers_in_flight_writes_before_returning() {
    signal_answers_in_flight_writes_before_returning(libc::SIGTERM).await;
}

/// SIGINT is the other registered signal and takes the same path.
#[tokio::test]
async fn sigint_answers_in_flight_writes_before_returning() {
    signal_answers_in_flight_writes_before_returning(libc::SIGINT).await;
}

/// `run` aborts the server at the drain deadline, runs cleanup on the reserve, and returns; the
/// parked handler finishes afterwards, its write landing after cleanup.
#[tokio::test]
async fn run_forces_drain_when_a_write_outlives_the_drain_deadline() {
    let _serial = SERIAL.lock().await;
    let ParkedWrite { repo, address, mut stream, fail, mut run } =
        parked_write(Duration::from_secs(2)).await;

    let triggered = Instant::now();
    fail.store(true, Ordering::SeqCst);
    wait_until_refusing(address).await;
    let reason = tokio::time::timeout(DEADLINE, &mut run)
        .await
        .expect("run must return by the deadline")
        .expect("run task panicked");
    assert_eq!(reason, ShutdownReason::TaskFailed("block ingestor"));
    let waited = triggered.elapsed();
    assert!(waited >= Duration::from_millis(1500), "drain must wait for its deadline: {waited:?}");
    assert!(waited < Duration::from_secs(3), "run must not wait for the straggler: {waited:?}");

    stream.write_all(MONITOR_BODY.as_bytes()).await.expect("send body");
    let final_head = tokio::time::timeout(DEADLINE, read_head(&mut stream))
        .await
        .expect("response within the deadline");
    assert!(final_head.starts_with("HTTP/1.1 201 Created"), "{final_head}");
    let monitors = repo.get_monitors(&NetworkId::default()).await.expect("monitors");
    assert_eq!(
        monitors.iter().map(|monitor| monitor.name.as_str()).collect::<Vec<_>>(),
        ["Shutdown Monitor"]
    );
}
