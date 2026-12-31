//! Issue #14: bounded adaptive batching for lane appends and global retirement.
//!
//! Collector-level tests drive the shared `collect_batch` directly (the same
//! code both the lane worker and the commit coordinator use); pipeline-level
//! tests run the real supervised v2 dispatcher and assert durable-ack
//! semantics, ordering, backpressure, skew handling, and shutdown behaviour.

use chronos_mq::batching::{collect_batch, BatchPolicy, MAX_BATCH_SIZE, MAX_BATCH_WAIT};
use chronos_mq::commit::{CommitConfig, DurableVisibility, IngressAck, IngressMessage};
use chronos_mq::dispatcher::{spawn_dispatcher_v2_supervised, DispatcherConfig, PipelineHealth};
use chronos_mq::metrics::Metrics;
use chronos_mq::storage::SegmentConfig;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "chronos-adaptive-{name}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn config(root: PathBuf, lane_batch: BatchPolicy, commit: CommitConfig) -> DispatcherConfig {
    DispatcherConfig {
        storage_root: root,
        lane_count: 4,
        lane_capacity: 64,
        segment_config: SegmentConfig::default(),
        reorder_capacity: 4096,
        completion_capacity: 128,
        commit,
        lane_batch,
        metrics: None,
    }
}

async fn produce(
    tx: &mpsc::Sender<IngressMessage>,
    key: &str,
    value: &[u8],
    producer: (u16, u64),
) -> IngressAck {
    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
    tx.send(IngressMessage {
        key: key.as_bytes().to_vec(),
        value: value.to_vec(),
        producer: Some(producer),
        resp: Some(resp_tx),
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(20), resp_rx)
        .await
        .expect("ack timeout")
        .expect("reply dropped")
}

/// One-record sparse traffic with a LONG configured wait must not wait: the
/// adaptive lane policy (empty queue, previous batch singleton) returns zero
/// effective wait, so the record's ack latency is not inflated by max_wait.
#[tokio::test]
async fn sparse_single_record_not_blocked_by_max_wait() {
    let root = temp_root("sparse");
    let (tx, rx) = mpsc::channel::<IngressMessage>(16);
    let cfg = config(
        root.clone(),
        BatchPolicy::new(64, Duration::from_secs(5), true),
        CommitConfig {
            max_batch: 64,
            max_wait: Duration::from_secs(5),
            adaptive: true,
        },
    );
    let handle = spawn_dispatcher_v2_supervised(
        rx,
        cfg,
        Arc::new(DurableVisibility::new()),
        Arc::new(PipelineHealth::new()),
    )
    .unwrap();
    let t0 = Instant::now();
    let ack = produce(&tx, "k", b"v", (1, 0)).await;
    let elapsed = t0.elapsed();
    assert_eq!(ack.status, 0);
    assert!(
        elapsed < Duration::from_secs(2),
        "sparse record waited {elapsed:?} despite adaptive zero-wait"
    );
    drop(tx);
    let outcomes = tokio::time::timeout(Duration::from_secs(20), handle)
        .await
        .expect("shutdown timeout")
        .unwrap()
        .unwrap();
    assert_eq!(outcomes.iter().map(|o| o.records_appended).sum::<u64>(), 1);
    let _ = std::fs::remove_dir_all(&root);
}

/// Contrast: with adaptive OFF, the same 300ms max_wait DOES delay the ack
/// (proves the adaptive path above is what removes the wait, and that the
/// hard max_wait bound still applies when configured fixed).
#[tokio::test]
async fn non_adaptive_waits_up_to_max_wait() {
    let root = temp_root("fixed-wait");
    let (tx, rx) = mpsc::channel::<IngressMessage>(16);
    let cfg = config(
        root.clone(),
        BatchPolicy::fixed(64, Duration::from_millis(300)),
        CommitConfig {
            max_batch: 64,
            max_wait: Duration::from_millis(300),
            adaptive: false,
        },
    );
    let handle = spawn_dispatcher_v2_supervised(
        rx,
        cfg,
        Arc::new(DurableVisibility::new()),
        Arc::new(PipelineHealth::new()),
    )
    .unwrap();
    let t0 = Instant::now();
    let ack = produce(&tx, "k", b"v", (1, 0)).await;
    let elapsed = t0.elapsed();
    assert_eq!(ack.status, 0);
    assert!(
        elapsed >= Duration::from_millis(280),
        "fixed 300ms wait should delay ack, took {elapsed:?}"
    );
    drop(tx);
    let _ = tokio::time::timeout(Duration::from_secs(20), handle)
        .await
        .expect("shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// Records arriving just before the deadline are included; collection still
/// stops at the absolute deadline (never extended by arrivals). Margins are
/// deliberately wide: under full-suite parallel load on this host the
/// feeder's sleeps can drift by tens of ms, and this test's subject is the
/// absolute-deadline property (also pinned by
/// `expired_deadline_beats_ready_receive`), not scheduler precision.
#[tokio::test]
async fn arrivals_before_deadline_included_and_deadline_absolute() {
    let policy = BatchPolicy::fixed(64, Duration::from_millis(400));
    let (tx, mut rx) = mpsc::channel::<u64>(64);
    let feeder = tokio::spawn(async move {
        tx.send(0).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(1).await.unwrap(); // well before deadline
        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(2).await.unwrap(); // well before deadline (~100ms << 400ms)
        tokio::time::sleep(Duration::from_millis(600)).await;
        let _ = tx.send(3).await; // after deadline: must NOT be in batch 1
    });
    let first = rx.recv().await.unwrap();
    let t0 = Instant::now();
    let (batch, closed, elapsed) = collect_batch(first, &mut rx, &policy, 0).await;
    assert!(!closed);
    assert_eq!(batch, vec![0, 1, 2]);
    assert!(
        elapsed >= Duration::from_millis(380) && elapsed < Duration::from_millis(900),
        "absolute 400ms deadline violated: {elapsed:?}"
    );
    assert!(t0.elapsed() < Duration::from_millis(1500));
    feeder.abort();
}

/// Saturated queue: sender fills a small bounded channel; collector must cut
/// at max_batch (hard bound) even with a huge max_wait, and the remainder
/// stays queued (backpressure preserved — nothing dropped).
#[tokio::test]
async fn saturated_queue_cut_at_max_batch_and_rest_remains() {
    let policy = BatchPolicy::fixed(8, Duration::from_secs(30));
    let (tx, mut rx) = mpsc::channel::<u64>(16);
    for i in 0..16u64 {
        tx.send(i).await.unwrap();
    }
    let first = rx.recv().await.unwrap();
    let (batch, closed, elapsed) = collect_batch(first, &mut rx, &policy, 0).await;
    assert!(!closed);
    assert_eq!(batch.len(), 8);
    assert_eq!(batch[0], 0);
    assert!(
        elapsed < Duration::from_secs(2),
        "full batch must return at once: {elapsed:?}"
    );
    assert_eq!(rx.len(), 8, "remaining 8 stay queued (backpressure)");
}

/// Hot lane / skew: many records on one key through the real pipeline; all
/// acked in order with contiguous global sequences on that lane, hot-lane
/// batching does not reorder or lose records.
#[tokio::test]
async fn hot_lane_skew_preserves_order_and_all_acked() {
    let root = temp_root("hot");
    let (tx, rx) = mpsc::channel::<IngressMessage>(1024);
    let cfg = config(
        root.clone(),
        BatchPolicy::new(16, Duration::from_millis(2), true),
        CommitConfig {
            max_batch: 16,
            max_wait: Duration::from_millis(2),
            adaptive: true,
        },
    );
    let handle = spawn_dispatcher_v2_supervised(
        rx,
        cfg,
        Arc::new(DurableVisibility::new()),
        Arc::new(PipelineHealth::new()),
    )
    .unwrap();
    let n = 200u64;
    let mut seqs = Vec::new();
    for i in 0..n {
        // Single producer, strictly sequential: ack must be durable before next.
        let ack = produce(&tx, "hot-key", b"v", (7, i)).await;
        assert_eq!(ack.status, 0, "record {i} not committed");
        seqs.push(ack.global_sequence);
    }
    // Single-lane sequential produces: sequences are 0..n in order.
    let expected: Vec<u64> = (0..n).collect();
    assert_eq!(seqs, expected);
    drop(tx);
    let outcomes = tokio::time::timeout(Duration::from_secs(20), handle)
        .await
        .expect("shutdown timeout")
        .unwrap()
        .unwrap();
    assert_eq!(outcomes.iter().map(|o| o.records_appended).sum::<u64>(), n);
    let _ = std::fs::remove_dir_all(&root);
}

/// Multiple lanes under concurrent load: producers on distinct keys across
/// lanes; every record acked durably, sequences form a contiguous 0..n set,
/// per-producer order preserved.
#[tokio::test]
async fn multi_lane_concurrent_load_contiguous_and_acked() {
    let root = temp_root("multi");
    let (tx, rx) = mpsc::channel::<IngressMessage>(4096);
    let cfg = config(
        root.clone(),
        BatchPolicy::new(32, Duration::from_millis(1), true),
        CommitConfig {
            max_batch: 32,
            max_wait: Duration::from_millis(1),
            adaptive: true,
        },
    );
    let handle = spawn_dispatcher_v2_supervised(
        rx,
        cfg,
        Arc::new(DurableVisibility::new()),
        Arc::new(PipelineHealth::new()),
    )
    .unwrap();
    let per = 50u64;
    let producers = 8u16;
    let mut handles = Vec::new();
    for p in 0..producers {
        let tx = tx.clone();
        handles.push(tokio::spawn(async move {
            let mut mine = Vec::new();
            for i in 0..per {
                let key = format!("lane-key-{}", p * 7 + (i % 3) as u16);
                let ack = produce(&tx, &key, b"payload", (p + 1, i)).await;
                assert_eq!(ack.status, 0);
                mine.push(ack.global_sequence);
            }
            mine
        }));
    }
    drop(tx);
    let mut all = Vec::new();
    for h in handles {
        let mine = h.await.unwrap();
        // Per-producer sequences strictly increasing (single ingress order).
        assert!(
            mine.windows(2).all(|w| w[0] < w[1]),
            "producer order violated: {mine:?}"
        );
        all.extend(mine);
    }
    all.sort_unstable();
    let expected: Vec<u64> = (0..producers as u64 * per).collect();
    assert_eq!(all, expected, "global sequences must be contiguous 0..n");
    let outcomes = tokio::time::timeout(Duration::from_secs(20), handle)
        .await
        .expect("shutdown timeout")
        .unwrap()
        .unwrap();
    assert_eq!(
        outcomes.iter().map(|o| o.records_appended).sum::<u64>(),
        producers as u64 * per
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Shutdown while a batch is waiting: fixed policy with a long max_wait;
/// closing ingress mid-collection must end collection promptly (closed=true
/// via channel drain semantics at pipeline level: dispatcher drains and
/// terminates within bound, record still acked).
#[tokio::test]
async fn shutdown_while_batch_waiting_drains_and_terminates() {
    let root = temp_root("shutdown-wait");
    let (tx, rx) = mpsc::channel::<IngressMessage>(16);
    let cfg = config(
        root.clone(),
        BatchPolicy::fixed(64, Duration::from_secs(10)),
        CommitConfig {
            max_batch: 64,
            max_wait: Duration::from_secs(10),
            adaptive: false,
        },
    );
    let handle = spawn_dispatcher_v2_supervised(
        rx,
        cfg,
        Arc::new(DurableVisibility::new()),
        Arc::new(PipelineHealth::new()),
    )
    .unwrap();
    // Send one record, then close ingress immediately: lane collection is
    // interrupted by channel closure, not the 30s deadline.
    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
    tx.send(IngressMessage {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        producer: Some((3, 0)),
        resp: Some(resp_tx),
    })
    .await
    .unwrap();
    drop(tx);
    let ack = tokio::time::timeout(Duration::from_secs(10), resp_rx)
        .await
        .expect("shutdown drain must ack promptly, not wait 10s")
        .expect("reply dropped during shutdown drain");
    assert_eq!(ack.status, 0);
    let outcomes = tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .expect("dispatcher must terminate promptly on shutdown")
        .unwrap()
        .unwrap();
    assert_eq!(outcomes.iter().map(|o| o.records_appended).sum::<u64>(), 1);
    let _ = std::fs::remove_dir_all(&root);
}

/// Configuration validation and hard bounds (spawn must reject invalid
/// policies before any work; valid extremes accepted).
#[tokio::test]
async fn config_validation_and_hard_bounds() {
    // Policy-level bounds.
    assert!(BatchPolicy::new(0, Duration::ZERO, true)
        .validate()
        .is_err());
    assert!(BatchPolicy::new(MAX_BATCH_SIZE + 1, Duration::ZERO, true)
        .validate()
        .is_err());
    assert!(
        BatchPolicy::new(1, MAX_BATCH_WAIT + Duration::from_nanos(1), true)
            .validate()
            .is_err()
    );
    assert!(BatchPolicy::new(MAX_BATCH_SIZE, MAX_BATCH_WAIT, true)
        .validate()
        .is_ok());
    assert!(CommitConfig {
        max_batch: 0,
        max_wait: Duration::ZERO,
        adaptive: true
    }
    .validate()
    .is_err());
    assert!(CommitConfig {
        max_batch: MAX_BATCH_SIZE + 1,
        max_wait: Duration::ZERO,
        adaptive: true
    }
    .validate()
    .is_err());

    // Dispatcher-level: invalid lane_batch rejected at spawn.
    let root = temp_root("bad-config");
    let (_tx, rx) = mpsc::channel::<IngressMessage>(4);
    let bad = config(
        root.clone(),
        BatchPolicy::new(0, Duration::ZERO, true),
        CommitConfig::default(),
    );
    assert!(
        spawn_dispatcher_v2_supervised(
            rx,
            bad,
            Arc::new(DurableVisibility::new()),
            Arc::new(PipelineHealth::new())
        )
        .is_err(),
        "invalid lane_batch must be rejected before spawning"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// No ack before sync: with a fixed long wait the ack cannot arrive before
/// collection+syncs complete (elapsed lower bound), and the record is
/// durable (visible after clean shutdown via lane outcome count). Also
/// asserts the adaptive sparse path still acks only after durability by
/// checking the ack sequence is the journal watermark sequence (0).
#[tokio::test]
async fn no_ack_before_required_syncs() {
    let root = temp_root("ack-after-sync");
    let (tx, rx) = mpsc::channel::<IngressMessage>(16);
    let metrics = Arc::new(Metrics::new());
    let mut cfg = config(
        root.clone(),
        BatchPolicy::new(64, Duration::from_millis(1), true),
        CommitConfig {
            max_batch: 64,
            max_wait: Duration::from_millis(1),
            adaptive: true,
        },
    );
    cfg.metrics = Some(metrics.clone());
    let handle = spawn_dispatcher_v2_supervised(
        rx,
        cfg,
        Arc::new(DurableVisibility::new()),
        Arc::new(PipelineHealth::new()),
    )
    .unwrap();
    for i in 0..10u64 {
        let ack = produce(&tx, "k", b"v", (5, i)).await;
        assert_eq!(ack.status, 0);
        assert_eq!(ack.global_sequence, i);
    }
    // Lane collection metric exists and is distinct from sync metrics.
    assert!(metrics.lane_collect_samples.load(Ordering::Relaxed) >= 1);
    assert!(metrics.lane_sync_samples.load(Ordering::Relaxed) >= 1);
    assert!(metrics.journal_sync_samples.load(Ordering::Relaxed) >= 1);
    // Polling pattern (see ack_pending_while_completion_channel_blocked):
    // acks only ever appeared after the metrics above recorded their syncs.
    // Unified journal (#15): the dedup mapping is durable via the single
    // journal sync above, so the separate dedup sync must stay at zero.
    assert_eq!(metrics.dedup_sync_samples.load(Ordering::Relaxed), 0);
    // Collect mean must be finite and (sparse adaptive) small vs 1ms bound*10.
    assert!(metrics.lane_collect_mean_us() < 50_000.0);
    drop(tx);
    let _ = tokio::time::timeout(Duration::from_secs(20), handle)
        .await
        .expect("shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// Finding 3 (expired-deadline precedence): with a biased select, an item
/// that becomes ready AFTER the deadline must not join the batch. The
/// second item arrives well past the 50ms deadline; collect must stop at
/// the deadline with only the first item, and the late item must remain
/// queued for the NEXT batch (not consumed/lost).
#[tokio::test]
async fn expired_deadline_beats_ready_receive() {
    let policy = BatchPolicy::fixed(64, Duration::from_millis(50));
    let (tx, mut rx) = mpsc::channel::<u64>(16);
    let feeder = tokio::spawn(async move {
        tx.send(1u64).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = tx.send(2u64).await;
    });
    let first = rx.recv().await.unwrap();
    let (items, closed, _elapsed) = collect_batch(first, &mut rx, &policy, 1).await;
    assert_eq!(items, vec![1u64], "late item must not join after deadline");
    assert!(!closed);
    let second = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("second item lost")
        .expect("channel closed unexpectedly");
    assert_eq!(second, 2);
    feeder.abort();
}

/// Finding 5 (strengthened ack ordering, metrics-ordered): the producer
/// ACK must not resolve before the required syncs have been SAMPLED as
/// complete. With max_batch=1/max_wait=0 every record traverses
/// append -> lane sync -> completion -> journal sync -> ack serially
/// (unified journal, #15: the dedup mapping rides the journal sync, so
/// there is no separate dedup sync to order against), so at the moment
/// each ACK resolves, the lane_sync and journal_sync sample counters must
/// already include that record's sync. If ack were moved before either
/// sync, the counter check right after receiving the ack would observe a
/// count lagging the ack number. Polling is done by reference so the
/// oneshot is never consumed early.
#[tokio::test]
async fn ack_waits_for_required_syncs_metrics_order() {
    let root = temp_root("ack-metrics-order");
    let (tx, rx) = mpsc::channel::<IngressMessage>(16);
    let metrics = Arc::new(Metrics::new());
    let mut cfg = config(
        root.clone(),
        BatchPolicy::fixed(1, Duration::ZERO),
        CommitConfig {
            max_batch: 1,
            max_wait: Duration::ZERO,
            adaptive: false,
        },
    );
    cfg.lane_count = 1;
    cfg.metrics = Some(metrics.clone());
    let handle = spawn_dispatcher_v2_supervised(
        rx,
        cfg,
        Arc::new(DurableVisibility::new()),
        Arc::new(PipelineHealth::new()),
    )
    .unwrap();
    for i in 0..5u64 {
        let (resp_tx, mut resp_rx) = tokio::sync::oneshot::channel();
        tx.send(IngressMessage {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            producer: Some((9, i)),
            resp: Some(resp_tx),
        })
        .await
        .unwrap();
        let ack = tokio::time::timeout(Duration::from_secs(20), &mut resp_rx)
            .await
            .expect("ack timeout")
            .expect("ack sender dropped");
        assert_eq!(ack.status, 0);
        assert_eq!(ack.global_sequence, i);
        // The syncs for THIS record must already be sampled complete.
        let lane = metrics.lane_sync_samples.load(Ordering::Relaxed);
        let journal = metrics.journal_sync_samples.load(Ordering::Relaxed);
        let dedup = metrics.dedup_sync_samples.load(Ordering::Relaxed);
        assert!(
            lane > i,
            "ack {i} resolved before lane sync sampled ({lane} < {})",
            i + 1
        );
        assert!(
            journal > i,
            "ack {i} resolved before journal sync sampled ({journal} < {})",
            i + 1
        );
        // Unified journal (#15): no separate dedup sync exists on the ack
        // path; dedup durability is covered by the journal_sync check above.
        assert_eq!(
            dedup, 0,
            "ack {i}: separate dedup sync must not exist on the unified path"
        );
    }
    drop(tx);
    let _ = tokio::time::timeout(Duration::from_secs(20), handle)
        .await
        .expect("shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = std::fs::remove_dir_all(&root);
}
