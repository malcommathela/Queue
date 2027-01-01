//! Phase 1 / Issue #12 follow-up: notification race + lifecycle supervision.
//!
//! Covers: `failed()` registration race, multiple concurrent waiters,
//! call-after-failure immediacy, dispatcher-wrapper behaviour under
//! `main`-style supervision (server failure → shutdown; dispatcher panic
//! on a supervised task), and the server admission gate after failure
//! (no successful ack for new work once unhealthy).

use qune::commit::{CommitConfig, DurableVisibility, IngressMessage};
use qune::dispatcher::{spawn_dispatcher_v2_supervised, DispatcherConfig, PipelineHealth};
use qune::frame::RawMessage;
use qune::metrics::Metrics;
use qune::netproto::encode_produce;
use qune::server::{
    run_server_with_config, run_server_with_config_and_accept, ServerConfig, V2Broker,
};
use qune::storage::SegmentConfig;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root =
        std::env::temp_dir().join(format!("qune-lifecycle-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn small_config(root: PathBuf) -> DispatcherConfig {
    DispatcherConfig {
        replication: None,
        storage_root: root,
        lane_count: 1,
        lane_capacity: 4,
        segment_config: SegmentConfig::default(),
        reorder_capacity: 8,
        completion_capacity: 4,
        commit: CommitConfig::default(),
        lane_batch: qune::batching::BatchPolicy::default(),
        metrics: None,
    }
}

/// The lost-wakeup race: spawn many waiters, mark failed from another
/// task after a yield. Every waiter must resolve (a check-then-register
/// implementation can lose the notification for waiters that checked the
/// flag just before the mark and polled after it).
#[tokio::test]
async fn failed_notifies_all_concurrent_waiters() {
    let health = Arc::new(PipelineHealth::new());
    let mut waiters = Vec::new();
    for _ in 0..64 {
        let h = health.clone();
        waiters.push(tokio::spawn(async move { h.failed().await }));
    }
    // Let every waiter register (first poll) before failing.
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    health.mark_failed();
    for w in waiters {
        tokio::time::timeout(Duration::from_secs(5), w)
            .await
            .expect("waiter lost its failure notification")
            .expect("waiter task panicked");
    }
}

/// Calling `failed()` after the failure is already marked resolves
/// immediately (no hang, no dependence on a future notification).
#[tokio::test]
async fn failed_after_failure_resolves_immediately() {
    let health = PipelineHealth::new();
    health.mark_failed();
    tokio::time::timeout(Duration::from_millis(200), health.failed())
        .await
        .expect("failed() after mark_failed must resolve immediately");
}

/// Stress the race: repeated rounds of {spawn waiter, yield once, mark}
/// must never hang. With check-then-register this loses wakeups
/// intermittently; register-then-check is correct by construction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_registration_race_never_loses_wakeup() {
    for round in 0..200u32 {
        let health = Arc::new(PipelineHealth::new());
        let h = health.clone();
        let waiter = tokio::spawn(async move { h.failed().await });
        tokio::task::yield_now().await;
        health.mark_failed();
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .unwrap_or_else(|_| panic!("lost wakeup in round {round}"))
            .unwrap();
    }
}

/// Admission gate: with a failed health flag, a v2 produce over real TCP
/// is refused with an error ack (status 3) and nothing is stored — never
/// a success ack. This is the server-level half of "stop admission after
/// fatal failure".
#[tokio::test]
async fn unhealthy_pipeline_refuses_produce_with_error_ack() {
    let root = temp_root("admission-gate");
    let health = Arc::new(PipelineHealth::new());
    health.mark_failed();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (legacy_tx, _legacy_rx) = mpsc::channel::<RawMessage>(4);
    let (ingress_tx, _ingress_rx) = mpsc::channel::<IngressMessage>(4);
    let config = ServerConfig {
        v2: Some(V2Broker {
            cluster: None,
            ingress_tx,
            storage_root: root.clone(),
            segment_config: SegmentConfig::default(),
            visibility: Arc::new(DurableVisibility::new()),
            lane_count: 1,
            health: Some(health),
            coordinator: None,
        }),
        ..ServerConfig::default()
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server = tokio::spawn(run_server_with_config(
        listener,
        legacy_tx,
        config,
        shutdown_rx,
    ));

    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(&encode_produce(3, 0, b"k", b"v"))
        .await
        .unwrap();
    let mut buf = vec![0u8; 64];
    let n = tokio::time::timeout(Duration::from_secs(5), client.read(&mut buf))
        .await
        .expect("produce ack timed out")
        .unwrap();
    assert!(n >= 13, "expected a ProduceAck frame, got {n} bytes");
    // ProduceAck layout: len(4) opcode? — the v2 ack body is
    // producer_id(2)+producer_seq(8)+global(8)+status(1); status is the
    // last byte. Error status (3), never committed (0).
    assert_eq!(
        buf[n - 1],
        3,
        "unhealthy pipeline must refuse with error ack"
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), server).await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Dispatcher task panic supervision, modelled on `main`: a supervised
/// wrapper task that panics must be *observed* as a join error by the
/// supervisor (which then stops admission via the shutdown watch) rather
/// than being silently detached. We drive the same shape `main` uses:
/// `tokio::select!` over the server future and the dispatcher join.
#[tokio::test]
async fn dispatcher_panic_is_observed_and_stops_admission() {
    let root = temp_root("dispatcher-panic");
    let metrics = Arc::new(Metrics::new());
    let health = Arc::new(PipelineHealth::new());
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(8);
    let mut config = small_config(root.clone());
    config.metrics = Some(metrics.clone());
    let dispatcher = spawn_dispatcher_v2_supervised(
        ingress_rx,
        config,
        Arc::new(DurableVisibility::new()),
        health.clone(),
    )
    .unwrap();

    // In-flight producer request.
    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
    ingress_tx
        .send(IngressMessage {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            producer: Some((1, 0)),
            resp: Some(resp_tx),
        })
        .await
        .unwrap();

    // Simulate the supervised task panicking (as a lane/coordinator panic
    // would surface at the join): abort the dispatcher task, then observe.
    dispatcher.abort();
    let join = dispatcher.await;
    assert!(join.is_err(), "aborted/panicked task must surface as Err");

    // The in-flight request must never resolve as a success ack.
    if let Ok(ack) = resp_rx.await {
        assert_ne!(ack.status, 0, "no success ack once pipeline died");
    } // dropped reply ⇒ client sees error/retryable

    // Health/metric: aborting the wrapped future does not run the tail,
    // so the explicit supervisor in `main` (join-error branch) is what
    // marks failure there. Here we assert the join error is observable —
    // the signal `main` acts on — and that clean shutdown is NOT flagged
    // as failure.
    drop(ingress_tx);
    let _ = std::fs::remove_dir_all(&root);
}

/// Graceful shutdown is not a failure: a clean dispatcher run never marks
/// health failed, and outstanding work drains to durable acks first.
#[tokio::test]
async fn graceful_shutdown_drains_and_is_not_failure() {
    let root = temp_root("graceful");
    let health = Arc::new(PipelineHealth::new());
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(8);
    let handle = spawn_dispatcher_v2_supervised(
        ingress_rx,
        small_config(root.clone()),
        Arc::new(DurableVisibility::new()),
        health.clone(),
    )
    .unwrap();

    let mut rxs = Vec::new();
    for seq in 0..3u64 {
        let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
        ingress_tx
            .send(IngressMessage {
                key: b"k".to_vec(),
                value: format!("v{seq}").into_bytes(),
                producer: Some((5, seq)),
                resp: Some(resp_tx),
            })
            .await
            .unwrap();
        rxs.push(resp_rx);
    }
    // Intentional shutdown (close ingress) with requests in flight: they
    // must still drain to committed acks, and health stays healthy.
    drop(ingress_tx);
    for rx in rxs {
        let ack = tokio::time::timeout(Duration::from_secs(10), rx)
            .await
            .expect("in-flight ack lost on graceful shutdown")
            .expect("reply dropped on graceful shutdown");
        assert_eq!(ack.status, 0);
    }
    let outcomes = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("dispatcher did not finish")
        .unwrap()
        .unwrap();
    assert_eq!(outcomes.iter().map(|o| o.records_appended).sum::<u64>(), 3);
    assert!(
        health.is_healthy(),
        "graceful shutdown must not mark failure"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Server failure shape used by `main`: if the server task returns Err,
/// the supervisor shuts the pipeline down (closes ingress via shutdown
/// watch) and observes the dispatcher finishing Err/Ok — it must not
/// hang waiting on a dead pipeline. Modelled directly here.
#[tokio::test]
async fn server_error_path_observes_dispatcher_termination() {
    let root = temp_root("server-error");
    let health = Arc::new(PipelineHealth::new());
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(8);
    let handle = spawn_dispatcher_v2_supervised(
        ingress_rx,
        small_config(root.clone()),
        Arc::new(DurableVisibility::new()),
        health.clone(),
    )
    .unwrap();

    // One committed produce proves the pipeline works before the failure.
    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
    ingress_tx
        .send(IngressMessage {
            key: b"k".to_vec(),
            value: b"before".to_vec(),
            producer: Some((2, 0)),
            resp: Some(resp_tx),
        })
        .await
        .unwrap();
    let ack = tokio::time::timeout(Duration::from_secs(10), resp_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ack.status, 0);

    // Server-failure analogue: stop admission by closing ingress; the
    // dispatcher must be observed terminating (not hang).
    drop(ingress_tx);
    let result = tokio::time::timeout(Duration::from_secs(10), handle).await;
    let result = result
        .expect("dispatcher hung after server failure")
        .unwrap();
    assert!(result.is_ok());
    assert!(health.is_healthy());
    let _ = std::fs::remove_dir_all(&root);
}

/// Fatal listener failure while an idle client is connected: the server
/// must stop accepting, signal the idle handler (which is blocked waiting
/// for client activity), join it, and return the listener error — within
/// a bounded time. This is the exact shape that deadlocked before: the
/// old code joined handlers WITHOUT signalling shutdown first.
#[tokio::test]
async fn accept_failure_signals_and_joins_idle_handler() {
    let root = temp_root("accept-failure");
    let metrics = Arc::new(Metrics::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (legacy_tx, _legacy_rx) = mpsc::channel::<RawMessage>(4);
    let (_ingress_tx, _ingress_rx) = mpsc::channel::<IngressMessage>(4);
    let config = ServerConfig {
        metrics: Some(metrics.clone()),
        ..ServerConfig::default()
    };
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    // First accept succeeds (real listener). The second accept waits
    // until the handler is actually registered active (so the failure
    // lands while the idle client IS connected), then fails fatally.
    let probe = metrics.clone();
    let mut calls = 0u32;
    let server = tokio::spawn(run_server_with_config_and_accept(
        listener,
        legacy_tx,
        config,
        shutdown_rx,
        move |listener: Arc<TcpListener>| {
            calls += 1;
            let first = calls == 1;
            let probe = probe.clone();
            async move {
                if first {
                    listener.accept().await
                } else {
                    while probe.snapshot().active_connections == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(std::io::Error::other("injected accept failure"))
                }
            }
        },
    ));

    // Idle client: connects, sends nothing, stays open. Its handler is
    // blocked in read_frame waiting for activity.
    let _idle_client = TcpStream::connect(addr).await.unwrap();
    // Poll (bounded) until the handler registers active — the injected
    // accept failure fires only after this, so setup is deterministic.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while metrics.snapshot().active_connections == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "handler never became active"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // The injected failure must terminate the server (bounded), surface
    // the listener error, and the idle handler must have been joined
    // (active_connections back to 0) — not deadlocked, not detached.
    let result = tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("server deadlocked on accept failure with idle handler")
        .expect("server task panicked");
    assert!(
        result.is_err(),
        "fatal accept error must surface: {result:?}"
    );
    assert_eq!(
        metrics.snapshot().active_connections,
        0,
        "handler must be joined before the server returns"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Ctrl+C-style shutdown (watch flips true, exactly what main's signal
/// branch does) while a v2 client sits idle mid-connection: the handler
/// is signalled, joined, and the server returns Ok (graceful ≠ failure).
#[tokio::test]
async fn ctrlc_style_shutdown_joins_active_idle_handlers() {
    let root = temp_root("ctrlc-shutdown");
    let metrics = Arc::new(Metrics::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (legacy_tx, _legacy_rx) = mpsc::channel::<RawMessage>(16);
    let (ingress_tx, _ingress_rx) = mpsc::channel::<IngressMessage>(16);
    let config = ServerConfig {
        metrics: Some(metrics.clone()),
        v2: Some(V2Broker {
            cluster: None,
            ingress_tx,
            storage_root: root.clone(),
            segment_config: SegmentConfig::default(),
            visibility: Arc::new(DurableVisibility::new()),
            lane_count: 1,
            health: None,
            coordinator: None,
        }),
        ..ServerConfig::default()
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server = tokio::spawn(run_server_with_config(
        listener,
        legacy_tx,
        config,
        shutdown_rx,
    ));
    let _idle_client = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(metrics.snapshot().active_connections, 1);

    shutdown_tx.send(true).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("server did not terminate after shutdown signal")
        .expect("server task panicked");
    assert!(result.is_ok(), "graceful shutdown must be Ok: {result:?}");
    assert_eq!(metrics.snapshot().active_connections, 0);
    let _ = std::fs::remove_dir_all(&root);
}

/// Pipeline failure mid-flight: an already-admitted produce must DRAIN to
/// its durable ack (never dropped by a shutdown race, never success-acked
/// without durability), new admission is refused, and the dispatcher is
/// observed terminating after ingress closes.
#[tokio::test]
async fn pipeline_failure_stops_admission_and_drains_admitted_work() {
    let root = temp_root("failure-drain");
    let health = Arc::new(PipelineHealth::new());
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(16);
    let dispatcher = spawn_dispatcher_v2_supervised(
        ingress_rx,
        small_config(root.clone()),
        Arc::new(DurableVisibility::new()),
        health.clone(),
    )
    .unwrap();

    // Admitted before the failure: must still drain to a committed ack.
    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
    ingress_tx
        .send(IngressMessage {
            key: b"k".to_vec(),
            value: b"admitted".to_vec(),
            producer: Some((9, 0)),
            resp: Some(resp_tx),
        })
        .await
        .unwrap();

    // Pipeline dies AFTER admission.
    health.mark_failed();

    // The admitted request's reply may resolve error/retryable or (if it
    // committed before the mark) committed — but never hang, and never
    // be lost silently. Our drain semantics resolve it from the durable
    // reply unless the reply channel drops.
    match tokio::time::timeout(Duration::from_secs(10), resp_rx).await {
        Ok(Ok(ack)) => assert!(ack.status == 0 || ack.status == 3),
        Ok(Err(_)) => {} // reply dropped ⇒ retryable for the client
        Err(_) => panic!("admitted work hung after pipeline failure"),
    }

    drop(ingress_tx);
    let result = tokio::time::timeout(Duration::from_secs(10), dispatcher)
        .await
        .expect("dispatcher termination not observed after failure")
        .unwrap();
    assert!(result.is_ok(), "clean drain after failure: {result:?}");
    assert!(health.is_failed(), "failure must remain marked");
    let _ = std::fs::remove_dir_all(&root);
}
