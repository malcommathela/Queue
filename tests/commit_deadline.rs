//! Phase 1 / Issue #12: absolute commit-batch deadline + pipeline supervision.
//!
//! The deadline property is tested against the same `collect_commit_batch`
//! helper both coordinators use, driven by a real mpsc channel fed on a
//! timer. Supervision is tested at the dispatcher level: a fatal storage
//! failure must mark the shared health flag failed (which is what stops
//! admission in `main`) and must never produce a success ack afterwards.

use qune::commit::{CommitConfig, DurableVisibility, IngressAck, IngressMessage};
use qune::dispatcher::{
    collect_commit_batch_for_test, spawn_dispatcher_v2_supervised, DispatcherConfig, PipelineHealth,
};
use qune::metrics::Metrics;
use qune::reorder::{Completion, CompletionEvent};
use qune::storage::{PartitionId, SegmentConfig};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root =
        std::env::temp_dir().join(format!("qune-deadline-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn event(sequence: u64) -> CompletionEvent {
    CompletionEvent {
        sequence,
        generation: 0,
        completion: Completion {
            partition: PartitionId(0),
            visible_end: qune::storage::LogOffset(sequence + 1),
        },
        producer: None,
        payload: None,
        resp: None,
    }
}

/// Sparse arrivals: items every 40ms, max_wait 100ms. The absolute-deadline
/// contract: collection stops ~100ms after the first item even though new
/// items keep arriving (with the old per-receive timeout it would run on
/// until max_batch or forever).
#[tokio::test]
async fn sparse_arrivals_stopped_by_absolute_deadline() {
    let (tx, mut rx) = mpsc::channel::<CompletionEvent>(64);
    let feeder = tokio::spawn(async move {
        for seq in 0..50u64 {
            let _ = tx.send(event(seq)).await;
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    });
    let config = CommitConfig {
        max_batch: 64,
        max_wait: Duration::from_millis(100),
        adaptive: false,
    };
    let start = Instant::now();
    let (batch, closed) = collect_commit_batch_for_test(&config, None, &mut rx).await;
    let elapsed = start.elapsed();
    feeder.abort();
    assert!(!closed);
    assert!(
        elapsed >= Duration::from_millis(95) && elapsed < Duration::from_millis(300),
        "batch took {elapsed:?}; absolute deadline is 100ms from first item"
    );
    assert!(
        batch.len() >= 2 && batch.len() <= 4,
        "got {} items",
        batch.len()
    );
    assert_eq!(batch[0].sequence, 0);
}

/// Continuous arrivals: items arrive constantly, but a full batch must
/// still cut collection at max_batch (hard bound), well before max_wait.
#[tokio::test]
async fn continuous_arrivals_cut_at_max_batch() {
    let (tx, mut rx) = mpsc::channel::<CompletionEvent>(64);
    let feeder = tokio::spawn(async move {
        for seq in 0..100u64 {
            let _ = tx.send(event(seq)).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    let config = CommitConfig {
        max_batch: 5,
        max_wait: Duration::from_secs(10),
        adaptive: false,
    };
    let start = Instant::now();
    let (batch, closed) = collect_commit_batch_for_test(&config, None, &mut rx).await;
    feeder.abort();
    assert!(!closed);
    assert_eq!(batch.len(), 5);
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "full batch must return immediately, took {:?}",
        start.elapsed()
    );
}

/// Full batch that is already queued with max_wait = 0: drains without
/// waiting at all.
#[tokio::test]
async fn zero_max_wait_drains_queued_only() {
    let (tx, mut rx) = mpsc::channel::<CompletionEvent>(64);
    for seq in 0..3u64 {
        tx.send(event(seq)).await.unwrap();
    }
    let config = CommitConfig {
        max_batch: 64,
        max_wait: Duration::ZERO,
        adaptive: false,
    };
    let start = Instant::now();
    let (batch, closed) = collect_commit_batch_for_test(&config, None, &mut rx).await;
    assert!(!closed);
    assert_eq!(batch.len(), 3);
    assert!(start.elapsed() < Duration::from_millis(200));
    drop(tx);
}

/// Channel closure mid-collection ends collection promptly with what was
/// gathered (the coordinator then retires those and shuts down explicitly).
#[tokio::test]
async fn channel_close_ends_collection_with_collected_items() {
    let (tx, mut rx) = mpsc::channel::<CompletionEvent>(64);
    let feeder = tokio::spawn(async move {
        let _ = tx.send(event(0)).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        let _ = tx.send(event(1)).await;
        // drop tx â†’ channel closes
    });
    let config = CommitConfig {
        max_batch: 64,
        max_wait: Duration::from_secs(10),
        adaptive: false,
    };
    let start = Instant::now();
    let (batch, closed) = collect_commit_batch_for_test(&config, None, &mut rx).await;
    let _ = feeder.await;
    assert!(closed, "closure must be reported, not hidden");
    assert_eq!(batch.len(), 2);
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "closure must end collection promptly, took {:?}",
        start.elapsed()
    );
}

/// Channel already closed with nothing in it: empty batch, closed=true.
#[tokio::test]
async fn closed_empty_channel_returns_empty() {
    let (tx, mut rx) = mpsc::channel::<CompletionEvent>(4);
    drop(tx);
    let config = CommitConfig {
        max_batch: 4,
        max_wait: Duration::from_secs(5),
        adaptive: false,
    };
    let (batch, closed) = collect_commit_batch_for_test(&config, None, &mut rx).await;
    assert!(closed);
    assert!(batch.is_empty());
}

/// Supervision: a fatal lane/storage failure marks the shared health flag
/// failed, the dispatcher task returns Err, and no success ack is ever
/// delivered for work attempted after the failure.
#[tokio::test]
async fn injected_storage_failure_marks_unhealthy_and_no_success_ack() {
    let root = temp_root("supervised-failure");
    // storage_root is a regular file â†’ journal/lane open fails fatally.
    let blocker = root.join("blocker");
    std::fs::write(&blocker, b"x").unwrap();

    let health = Arc::new(PipelineHealth::new());
    let metrics = Arc::new(Metrics::new());
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(4);
    let config = DispatcherConfig {
        replication: None,
        storage_root: blocker,
        lane_count: 1,
        lane_capacity: 4,
        segment_config: SegmentConfig::default(),
        reorder_capacity: 4,
        completion_capacity: 4,
        commit: CommitConfig::default(),
        lane_batch: qune::batching::BatchPolicy::default(),
        metrics: Some(metrics.clone()),
    };
    let handle = spawn_dispatcher_v2_supervised(
        ingress_rx,
        config,
        Arc::new(DurableVisibility::new()),
        health.clone(),
    )
    .unwrap();

    // A producer request that can never be durably committed must resolve
    // as an error ack (status 3) or a dropped reply â€” never status 0.
    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel::<IngressAck>();
    let sent = ingress_tx
        .send(IngressMessage {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            producer: Some((1, 0)),
            resp: Some(resp_tx),
        })
        .await;
    if sent.is_ok() {
        if let Ok(ack) = resp_rx.await {
            assert_ne!(ack.status, 0, "no success ack after fatal failure");
        } // dropped reply is also acceptable (unclear â‡’ retryable)
    }

    // Health is marked failed, supervisor future resolves, metric counts it.
    tokio::time::timeout(Duration::from_secs(10), health.failed())
        .await
        .expect("health.failed() must resolve after fatal failure");
    assert!(health.is_failed());
    assert_eq!(metrics.snapshot().pipeline_failures, 1);

    let result = handle.await.unwrap();
    assert!(result.is_err(), "fatal failure must propagate: {result:?}");
    let _ = std::fs::remove_dir_all(&root);
}

/// Healthy pipeline: health is not marked failed on a clean run, and the
/// supervisor future does not resolve spuriously.
#[tokio::test]
async fn healthy_pipeline_does_not_mark_failed() {
    let root = temp_root("supervised-ok");
    let health = Arc::new(PipelineHealth::new());
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(8);
    let config = DispatcherConfig {
        replication: None,
        storage_root: root.clone(),
        lane_count: 1,
        lane_capacity: 4,
        segment_config: SegmentConfig::default(),
        reorder_capacity: 8,
        completion_capacity: 4,
        commit: CommitConfig::default(),
        lane_batch: qune::batching::BatchPolicy::default(),
        metrics: None,
    };
    let handle = spawn_dispatcher_v2_supervised(
        ingress_rx,
        config,
        Arc::new(DurableVisibility::new()),
        health.clone(),
    )
    .unwrap();

    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel::<IngressAck>();
    ingress_tx
        .send(IngressMessage {
            key: b"k".to_vec(),
            value: b"hello".to_vec(),
            producer: Some((9, 0)),
            resp: Some(resp_tx),
        })
        .await
        .unwrap();
    let ack = tokio::time::timeout(Duration::from_secs(10), resp_rx)
        .await
        .expect("ack timed out")
        .expect("reply dropped");
    assert_eq!(ack.status, 0);
    assert!(!health.is_failed());

    drop(ingress_tx);
    let result = handle.await.unwrap().unwrap();
    assert_eq!(result.iter().map(|o| o.records_appended).sum::<u64>(), 1);
    assert!(health.is_healthy());
    let _ = std::fs::remove_dir_all(&root);
}
