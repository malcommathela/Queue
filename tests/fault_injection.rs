use qune::commit::DurableVisibility;
use qune::commit::IngressMessage;
use qune::commit::{CommitJournal, JournalEntry};
use qune::consumer::{GroupId, InMemoryVisibility};
use qune::consumer_coordinator::{ConsumerConfig, ConsumerCoordinator, ManualClock};
use qune::dispatcher::{
    spawn_dispatcher_v2_supervised, DispatcherConfig, HealthState, PipelineHealth,
};
use qune::storage::{LogOffset, LogReader, PartitionId, SegmentConfig, SegmentedLog, StorageError};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!("qune-fault-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn config() -> SegmentConfig {
    SegmentConfig {
        max_segment_size: 4096,
        max_segment_age: None,
        max_record_size: 8192,
    }
}

fn entry(sequence: u64, partition: u32, offset: u64) -> JournalEntry {
    JournalEntry {
        sequence,
        partition: PartitionId(partition),
        offset: LogOffset(offset),
        visible_end: LogOffset(offset + 1),
        producer: None,
    }
}

#[tokio::test]
async fn segment_append_failure_leaves_no_partial_state() {
    let root = temp_root("append-failure");
    let partition = PartitionId(0);
    {
        let mut log = SegmentedLog::open(&root, partition, config())
            .await
            .unwrap();
        log.append(0, b"k", b"v0").await.unwrap();
        log.sync_active().await.unwrap();
        log.fail_next_append();
        let err = log.append(1, b"k", b"v1").await.unwrap_err();
        assert!(matches!(err, StorageError::Io(_)));
    }
    let mut log = SegmentedLog::open(&root, partition, config())
        .await
        .unwrap();
    assert_eq!(log.end_offset(), LogOffset(1));
    let position = log.append(1, b"k", b"v1").await.unwrap();
    assert_eq!(position.offset, LogOffset(1));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn segment_partial_append_is_torn_and_truncated_on_recovery() {
    let root = temp_root("partial-append");
    let partition = PartitionId(1);
    {
        let mut log = SegmentedLog::open(&root, partition, config())
            .await
            .unwrap();
        log.append(0, b"k", b"v0").await.unwrap();
        log.sync_active().await.unwrap();
        log.fail_next_partial_append();
        let err = log.append(1, b"k", b"v1").await.unwrap_err();
        assert!(matches!(err, StorageError::Io(_)));
    }
    let mut log = SegmentedLog::open(&root, partition, config())
        .await
        .unwrap();
    assert_eq!(log.end_offset(), LogOffset(1));
    assert!(log.recovery().torn_tail_truncated_bytes > 0);
    let position = log.append(1, b"k", b"v1").await.unwrap();
    assert_eq!(position.offset, LogOffset(1));
    let mut reader = LogReader::open(&root, partition, config(), LogOffset::ZERO)
        .await
        .unwrap();
    let first = reader.next_record().await.unwrap().unwrap();
    assert_eq!(first.value, b"v0");
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn segment_sync_failure_is_uncertain_until_recovery() {
    let root = temp_root("sync-failure");
    let partition = PartitionId(2);
    {
        let mut log = SegmentedLog::open(&root, partition, config())
            .await
            .unwrap();
        log.append(0, b"k", b"v0").await.unwrap();
        log.fail_next_sync();
        let err = log.sync_active().await.unwrap_err();
        assert!(matches!(err, StorageError::Io(_)));
    }
    let mut reader = LogReader::open(&root, partition, config(), LogOffset::ZERO)
        .await
        .unwrap();
    let record = reader.next_record().await.unwrap().unwrap();
    assert_eq!(record.value, b"v0");
    let mut log = SegmentedLog::open(&root, partition, config())
        .await
        .unwrap();
    assert_eq!(log.end_offset(), LogOffset(1));
    let position = log.append(1, b"k", b"v1").await.unwrap();
    assert_eq!(position.offset, LogOffset(1));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn journal_write_failure_does_not_advance_watermark() {
    let root = temp_root("journal-write-failure");
    {
        let mut journal = CommitJournal::open(&root).await.unwrap();
        journal.append_batch(&[entry(0, 0, 0)]).await.unwrap();
        journal.fail_next_write();
        let err = journal.append_batch(&[entry(1, 0, 1)]).await.unwrap_err();
        assert!(matches!(err, StorageError::Io(_)));
        assert_eq!(journal.watermark(), Some(0));
    }
    let mut journal = CommitJournal::open(&root).await.unwrap();
    assert_eq!(journal.watermark(), Some(0));
    assert_eq!(journal.entry_count(), 1);
    journal.append_batch(&[entry(1, 0, 1)]).await.unwrap();
    assert_eq!(journal.watermark(), Some(1));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn journal_sync_failure_recovery_establishes_actual_state() {
    let root = temp_root("journal-sync-failure");
    {
        let mut journal = CommitJournal::open(&root).await.unwrap();
        journal.append_batch(&[entry(0, 0, 0)]).await.unwrap();
        journal.fail_next_sync();
        let err = journal.append_batch(&[entry(1, 0, 1)]).await.unwrap_err();
        assert!(matches!(err, StorageError::Io(_)));
        assert_eq!(journal.watermark(), Some(0));
    }
    let reopened = CommitJournal::open(&root).await.unwrap();
    assert_eq!(reopened.watermark(), Some(1));
    assert_eq!(reopened.entry_count(), 2);
    assert_eq!(reopened.visible_end(PartitionId(0)), LogOffset(2));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn consumer_journal_failure_rejects_ack_without_progress() {
    let root = temp_root("consumer-journal-failure");
    let partition = PartitionId(3);
    let visibility = Arc::new(InMemoryVisibility::new());
    {
        let mut log = SegmentedLog::open(&root, partition, config())
            .await
            .unwrap();
        log.append(0, b"k", b"v0").await.unwrap();
        log.sync_active().await.unwrap();
    }
    visibility.advance(partition, LogOffset(1));
    let coordinator = ConsumerCoordinator::open(
        &root,
        config(),
        visibility,
        ConsumerConfig::default(),
        Arc::new(ManualClock::new(0)),
        None,
    )
    .await
    .unwrap();
    let group = GroupId::new("g").unwrap();
    let joined = coordinator.join(&group, partition).await.unwrap();
    let delivered = coordinator
        .fetch(&group, partition, joined.generation, 1)
        .await
        .unwrap();
    coordinator.set_journal_failure(true).await;
    let err = coordinator
        .ack(
            &group,
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        qune::consumer_coordinator::CoordinatorError::Storage(_)
    ));
    assert_eq!(
        coordinator
            .committed_offset(&group, partition)
            .await
            .unwrap(),
        LogOffset::ZERO
    );
    coordinator.set_journal_failure(false).await;
    let outcome = coordinator
        .ack(
            &group,
            partition,
            joined.generation,
            delivered[0].delivery_id,
            delivered[0].offset,
        )
        .await
        .unwrap();
    assert_eq!(outcome.committed, LogOffset(1));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn health_state_transitions_are_explicit_and_terminal_failures_stick() {
    let health = PipelineHealth::new();
    assert_eq!(health.state(), HealthState::Starting);
    assert!(health.is_live());
    assert!(!health.is_ready());
    health.mark_ready();
    assert_eq!(health.state(), HealthState::Ready);
    assert!(health.is_ready());
    health.mark_failed();
    assert_eq!(health.state(), HealthState::Unhealthy);
    assert!(!health.is_live());
    assert!(!health.is_ready());
    health.mark_ready();
    assert_eq!(health.state(), HealthState::Unhealthy);
    health.mark_stopped();
    assert_eq!(health.state(), HealthState::Unhealthy);

    let clean = PipelineHealth::new();
    clean.mark_ready();
    clean.mark_stopped();
    assert_eq!(clean.state(), HealthState::Stopped);
    assert!(!clean.is_ready());
    assert!(clean.is_healthy());
}

#[tokio::test]
async fn dispatcher_reaches_ready_then_stopped_on_clean_drain() {
    let root = temp_root("health-ready");
    let health = Arc::new(PipelineHealth::new());
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(8);
    let handle = spawn_dispatcher_v2_supervised(
        ingress_rx,
        DispatcherConfig {
            replication: None,
            storage_root: root.clone(),
            lane_count: 1,
            lane_capacity: 4,
            segment_config: config(),
            reorder_capacity: 8,
            completion_capacity: 4,
            ..DispatcherConfig::default()
        },
        Arc::new(DurableVisibility::new()),
        health.clone(),
    )
    .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while health.state() != HealthState::Ready {
        assert!(
            std::time::Instant::now() < deadline,
            "pipeline never became ready"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(health.is_live());
    drop(ingress_tx);
    let result = handle.await.unwrap().unwrap();
    assert!(result.iter().all(|o| o.records_appended == 0));
    assert_eq!(health.state(), HealthState::Stopped);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn storage_root_as_file_fails_closed_at_open() {
    let root = temp_root("root-is-file");
    let blocker = root.join("blocker");
    std::fs::write(&blocker, b"x").unwrap();
    let err = match SegmentedLog::open(&blocker, PartitionId(0), config()).await {
        Ok(_) => panic!("expected open failure"),
        Err(e) => e,
    };
    assert!(matches!(err, StorageError::Io(_)));
    let _ = std::fs::remove_dir_all(&root);
}
