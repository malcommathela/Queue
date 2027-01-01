use chronos_mq::consumer::{list_legacy_committed, persist_committed, GroupId, InMemoryVisibility};
use chronos_mq::consumer_coordinator::{Clock, ConsumerConfig, ConsumerCoordinator, ManualClock};
use chronos_mq::retention::{
    enforce_retention, ConsumerPinInput, RetentionFaults, RetentionPolicy,
};
use chronos_mq::storage::{
    load_retention_manifest, persist_retention_manifest, recover_next_sequence, LogOffset,
    LogReader, PartitionId, PendingDelete, RetentionManifest, SegmentConfig, SegmentedLog,
    StorageError,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "chronos-retention-{name}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn seg_config() -> SegmentConfig {
    SegmentConfig {
        max_segment_size: 128,
        max_segment_age: None,
        max_record_size: 8192,
    }
}

async fn seed(
    root: &std::path::Path,
    partition: PartitionId,
    count: u64,
    seq_start: u64,
) -> (LogOffset, Vec<LogOffset>) {
    let mut log = SegmentedLog::open(root, partition, seg_config())
        .await
        .unwrap();
    for i in 0..count {
        log.append(seq_start + i, b"key", format!("value-{i}").as_bytes())
            .await
            .unwrap();
    }
    let bases: Vec<LogOffset> = log.segments().iter().map(|s| s.base_offset).collect();
    let end = log.end_offset();
    drop(log);
    (end, bases)
}

async fn enforce(
    root: &std::path::Path,
    partition: PartitionId,
    policy: RetentionPolicy,
    visible_end: LogOffset,
    pins: &[ConsumerPinInput],
) -> Result<chronos_mq::retention::RetentionReport, StorageError> {
    enforce_retention(
        root,
        partition,
        seg_config(),
        &policy,
        visible_end,
        pins,
        SystemTime::now() + Duration::from_secs(3600),
        10_000_000,
        RetentionFaults::default(),
    )
    .await
}

fn pin(committed: u64) -> ConsumerPinInput {
    ConsumerPinInput {
        group: "g".to_string(),
        committed: LogOffset(committed),
        reliable: true,
        session_active: true,
        last_activity_ms: 10_000_000,
    }
}

#[tokio::test]
async fn disabled_by_default_deletes_nothing() {
    let root = temp_root("disabled");
    let partition = PartitionId(0);
    let (end, bases) = seed(&root, partition, 12, 0).await;
    assert!(bases.len() > 1);
    let report = enforce(&root, partition, RetentionPolicy::default(), end, &[])
        .await
        .unwrap();
    assert_eq!(report.segments_deleted, 0);
    let log = SegmentedLog::open(&root, partition, seg_config())
        .await
        .unwrap();
    assert_eq!(log.end_offset(), end);
    assert_eq!(log.start_offset(), LogOffset::ZERO);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn byte_age_and_count_policies_delete_sealed_only() {
    let root = temp_root("byte");
    let partition = PartitionId(1);
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let sealed = bases.len() - 1;
    let policy = RetentionPolicy {
        max_bytes_per_partition: Some(1),
        ..RetentionPolicy::default()
    };
    let report = enforce(&root, partition, policy, end, &[]).await.unwrap();
    assert_eq!(report.segments_deleted as usize, sealed);
    assert!(report.bytes_reclaimed > 0);
    assert_eq!(report.retained_start, *bases.last().unwrap());
    let log = SegmentedLog::open(&root, partition, seg_config())
        .await
        .unwrap();
    assert_eq!(log.end_offset(), end);
    assert_eq!(log.start_offset(), *bases.last().unwrap());
    let _ = std::fs::remove_dir_all(&root);

    let root = temp_root("age");
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let policy = RetentionPolicy {
        max_age: Some(Duration::from_secs(60)),
        ..RetentionPolicy::default()
    };
    let report = enforce(&root, partition, policy, end, &[]).await.unwrap();
    assert_eq!(report.segments_deleted as usize, bases.len() - 1);
    let _ = std::fs::remove_dir_all(&root);

    let root = temp_root("count");
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let policy = RetentionPolicy {
        max_sealed_segments: Some(1),
        ..RetentionPolicy::default()
    };
    let report = enforce(&root, partition, policy, end, &[]).await.unwrap();
    assert_eq!(report.segments_deleted as usize, bases.len() - 2);
    assert!(report.retained_start.0 > 0);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn combined_policy_is_union_gated_by_visibility_and_pins() {
    let root = temp_root("combined-visibility");
    let partition = PartitionId(2);
    let _ = seed(&root, partition, 12, 0).await;
    let policy = RetentionPolicy {
        max_bytes_per_partition: Some(1),
        ..RetentionPolicy::default()
    };
    let report = enforce(&root, partition, policy, LogOffset::ZERO, &[])
        .await
        .unwrap();
    assert_eq!(report.segments_deleted, 0);
    assert!(report.blocked_by_durability >= 1);
    let _ = std::fs::remove_dir_all(&root);

    let root = temp_root("combined-pin");
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let report = enforce(
        &root,
        partition,
        RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..RetentionPolicy::default()
        },
        end,
        &[pin(bases[1].0)],
    )
    .await
    .unwrap();
    assert_eq!(report.segments_deleted, 1);
    assert!(report.blocked_by_consumer >= 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn active_segment_never_deleted_and_multiple_group_minimum() {
    let root = temp_root("active");
    let partition = PartitionId(3);
    let (end, _) = seed(&root, partition, 2, 0).await;
    let report = enforce(
        &root,
        partition,
        RetentionPolicy {
            max_sealed_segments: Some(0),
            max_bytes_per_partition: Some(0),
            ..RetentionPolicy::default()
        },
        end,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(report.segments_deleted, 0);
    let _ = std::fs::remove_dir_all(&root);

    let root = temp_root("multi-group");
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let mut second = pin(bases[2].0);
    second.group = "h".to_string();
    let report = enforce(
        &root,
        partition,
        RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..RetentionPolicy::default()
        },
        end,
        &[pin(bases[1].0), second],
    )
    .await
    .unwrap();
    assert_eq!(report.segments_deleted, 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn legacy_offsets_pin_and_expired_reliable_groups_release() {
    let root = temp_root("legacy-pin");
    let partition = PartitionId(4);
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let group = GroupId::new("legacy-g").unwrap();
    persist_committed(&root, &group, partition, bases[1])
        .await
        .unwrap();
    let legacy = list_legacy_committed(&root, partition).await.unwrap();
    assert_eq!(legacy.len(), 1);
    let pins: Vec<ConsumerPinInput> = legacy
        .iter()
        .map(|(g, committed)| ConsumerPinInput {
            group: g.as_str().to_string(),
            committed: *committed,
            reliable: false,
            session_active: false,
            last_activity_ms: 0,
        })
        .collect();
    let report = enforce(
        &root,
        partition,
        RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..RetentionPolicy::default()
        },
        end,
        &pins,
    )
    .await
    .unwrap();
    assert_eq!(report.segments_deleted, 1);
    let _ = std::fs::remove_dir_all(&root);

    let root = temp_root("expired-group");
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let mut expired = pin(0);
    expired.session_active = false;
    expired.last_activity_ms = 0;
    let policy = RetentionPolicy {
        max_bytes_per_partition: Some(1),
        group_expiry: Some(Duration::from_secs(1)),
        ..RetentionPolicy::default()
    };
    let report = enforce(&root, partition, policy, end, &[expired])
        .await
        .unwrap();
    assert_eq!(report.segments_deleted as usize, bases.len() - 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn consumer_below_retained_start_gets_explicit_error_and_new_group_starts_at_retained() {
    let root = temp_root("below-start");
    let partition = PartitionId(5);
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let retained = *bases.last().unwrap();
    enforce(
        &root,
        partition,
        RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..RetentionPolicy::default()
        },
        end,
        &[],
    )
    .await
    .unwrap();
    let error = match LogReader::open(&root, partition, seg_config(), LogOffset::ZERO).await {
        Ok(_) => panic!("expected offset out of range"),
        Err(e) => e,
    };
    match error {
        StorageError::OffsetOutOfRange {
            offset,
            start,
            end: log_end,
        } => {
            assert_eq!(offset, LogOffset::ZERO);
            assert_eq!(start, retained);
            assert_eq!(log_end, end);
        }
        other => panic!("unexpected error: {other:?}"),
    }

    let visibility = Arc::new(InMemoryVisibility::new());
    visibility.advance(partition, end);
    let coordinator = ConsumerCoordinator::open(
        &root,
        seg_config(),
        visibility,
        ConsumerConfig::default(),
        Arc::new(ManualClock::new(0)),
        None,
    )
    .await
    .unwrap();
    let joined = coordinator
        .join(&GroupId::new("fresh").unwrap(), partition)
        .await
        .unwrap();
    let delivered = coordinator
        .fetch(
            &GroupId::new("fresh").unwrap(),
            partition,
            joined.generation,
            100,
        )
        .await
        .unwrap();
    assert!(!delivered.is_empty());
    assert_eq!(delivered[0].offset, retained);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn append_and_sequence_recovery_continue_after_retention() {
    let root = temp_root("append-after");
    let partition = PartitionId(0);
    let (end, _) = seed(&root, partition, 12, 100).await;
    enforce(
        &root,
        partition,
        RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..RetentionPolicy::default()
        },
        end,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        recover_next_sequence(&root, 1, seg_config()).await.unwrap(),
        112
    );
    let mut log = SegmentedLog::open(&root, partition, seg_config())
        .await
        .unwrap();
    let position = log.append(112, b"key", b"after").await.unwrap();
    assert_eq!(position.offset, end);
    assert_eq!(log.end_offset(), LogOffset(end.0 + 1));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn empty_retained_log_recovers_at_retained_offset() {
    let root = temp_root("empty-retained");
    let partition = PartitionId(7);
    let (end, _) = seed(&root, partition, 4, 0).await;
    let report = enforce(
        &root,
        partition,
        RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..RetentionPolicy::default()
        },
        end,
        &[],
    )
    .await
    .unwrap();
    assert!(report.segments_deleted >= 1);
    let log = SegmentedLog::open(&root, partition, seg_config())
        .await
        .unwrap();
    assert_eq!(log.end_offset(), end);
    let _ = std::fs::remove_dir_all(&root);

    let root = temp_root("empty-manifest");
    let dir = partition.path_in(&root);
    std::fs::create_dir_all(&dir).unwrap();
    persist_retention_manifest(
        &dir,
        &RetentionManifest {
            retained_start: LogOffset(42),
            pending_delete: None,
        },
    )
    .await
    .unwrap();
    let mut log = SegmentedLog::open(&root, partition, seg_config())
        .await
        .unwrap();
    assert_eq!(log.start_offset(), LogOffset(42));
    assert_eq!(log.end_offset(), LogOffset(42));
    let position = log.append(7, b"key", b"value").await.unwrap();
    assert_eq!(position.offset, LogOffset(42));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn crash_after_intent_rolls_back_and_after_delete_completes() {
    let root = temp_root("crash-intent");
    let partition = PartitionId(8);
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let dir = partition.path_in(&root);
    let second_base = bases[1];
    persist_retention_manifest(
        &dir,
        &RetentionManifest {
            retained_start: LogOffset::ZERO,
            pending_delete: Some(PendingDelete {
                base: LogOffset::ZERO,
                target_start: second_base,
            }),
        },
    )
    .await
    .unwrap();
    let log = SegmentedLog::open(&root, partition, seg_config())
        .await
        .unwrap();
    assert_eq!(log.start_offset(), LogOffset::ZERO);
    assert_eq!(log.segments().len(), bases.len());
    drop(log);

    std::fs::remove_file(dir.join(format!("{:020}.seg", 0))).unwrap();
    persist_retention_manifest(
        &dir,
        &RetentionManifest {
            retained_start: LogOffset::ZERO,
            pending_delete: Some(PendingDelete {
                base: LogOffset::ZERO,
                target_start: second_base,
            }),
        },
    )
    .await
    .unwrap();
    let log = SegmentedLog::open(&root, partition, seg_config())
        .await
        .unwrap();
    assert_eq!(log.start_offset(), second_base);
    assert_eq!(log.end_offset(), end);
    assert_eq!(log.segments().len(), bases.len() - 1);
    let manifest = load_retention_manifest(&dir).await.unwrap();
    assert_eq!(manifest.pending_delete, None);
    assert_eq!(manifest.retained_start, second_base);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn deletion_failure_fails_closed_and_corrupt_manifest_rejected() {
    let root = temp_root("delete-failure");
    let partition = PartitionId(9);
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let result = enforce_retention(
        &root,
        partition,
        seg_config(),
        &RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..RetentionPolicy::default()
        },
        end,
        &[],
        SystemTime::now(),
        0,
        RetentionFaults { fail_delete: true },
    )
    .await;
    assert!(result.is_err());
    let dir = partition.path_in(&root);
    let manifest = load_retention_manifest(&dir).await.unwrap();
    assert_eq!(manifest.retained_start, LogOffset::ZERO);
    assert_eq!(manifest.pending_delete, None);
    assert!(dir.join(format!("{:020}.seg", 0)).exists());
    let _ = bases;
    let _ = std::fs::remove_dir_all(&root);

    let root = temp_root("corrupt-manifest");
    let _ = seed(&root, partition, 2, 0).await;
    let dir = partition.path_in(&root);
    std::fs::write(dir.join("retention.manifest"), b"garbage").unwrap();
    let error = match SegmentedLog::open(&root, partition, seg_config()).await {
        Ok(_) => panic!("expected corrupt manifest error"),
        Err(e) => e,
    };
    assert!(matches!(error, StorageError::Corruption { .. }));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn sequence_floor_survives_rotation_crash_and_retention() {
    let root = temp_root("sequence-floor");
    let partition = PartitionId(0);
    let (end, bases) = seed(&root, partition, 8, 100).await;
    {
        let mut log = SegmentedLog::open(&root, partition, seg_config())
            .await
            .unwrap();
        log.sync_active().await.unwrap();
    }
    // Simulate a crash during rotation: empty active segment exists at the
    // end offset, no further record was appended to it.
    let dir = partition.path_in(&root);
    let rotated = dir.join(format!("{:020}.seg", end.0));
    std::fs::write(&rotated, b"").unwrap();
    assert!(bases.len() >= 2);
    let report = enforce(
        &root,
        partition,
        RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..RetentionPolicy::default()
        },
        end,
        &[],
    )
    .await
    .unwrap();
    assert!(report.segments_deleted >= 1);
    assert_eq!(
        recover_next_sequence(&root, 1, seg_config()).await.unwrap(),
        108
    );
    let mut log = SegmentedLog::open(&root, partition, seg_config())
        .await
        .unwrap();
    assert_eq!(log.end_offset(), end);
    let reused = log.append(107, b"key", b"reused").await.unwrap_err();
    assert!(matches!(reused, StorageError::Corruption { .. }));
    let position = log.append(108, b"key", b"fresh").await.unwrap();
    assert_eq!(position.offset, end);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn sequence_checkpoint_torn_tail_and_legacy_absence() {
    let root = temp_root("checkpoint-torn");
    let partition = PartitionId(0);
    let (end, _) = seed(&root, partition, 6, 50).await;
    {
        let mut log = SegmentedLog::open(&root, partition, seg_config())
            .await
            .unwrap();
        log.sync_active().await.unwrap();
    }
    let dir = partition.path_in(&root);
    let checkpoint = dir.join("sequence.checkpoint");
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&checkpoint)
            .unwrap();
        file.write_all(&[0u8, 0, 0, 13, 1, 0]).unwrap();
        file.sync_all().unwrap();
    }
    assert_eq!(
        recover_next_sequence(&root, 1, seg_config()).await.unwrap(),
        56
    );
    std::fs::remove_file(&checkpoint).unwrap();
    assert_eq!(
        recover_next_sequence(&root, 1, seg_config()).await.unwrap(),
        56
    );
    assert_eq!(
        SegmentedLog::open(&root, partition, seg_config())
            .await
            .unwrap()
            .end_offset(),
        end
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn multi_lane_global_sequence_survives_retention_of_max_lane() {
    let root = temp_root("sequence-multilane");
    let partition0 = PartitionId(0);
    let partition1 = PartitionId(1);
    let (end0, _) = seed(&root, partition0, 4, 0).await;
    let (end1, _) = seed(&root, partition1, 4, 100).await;
    for (partition, end) in [(partition0, end0), (partition1, end1)] {
        let mut log = SegmentedLog::open(&root, partition, seg_config())
            .await
            .unwrap();
        log.sync_active().await.unwrap();
        let dir = partition.path_in(&root);
        std::fs::write(dir.join(format!("{:020}.seg", end.0)), b"").unwrap();
    }
    enforce(
        &root,
        partition1,
        RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..RetentionPolicy::default()
        },
        end1,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        recover_next_sequence(&root, 2, seg_config()).await.unwrap(),
        104
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn coordinator_pins_and_expired_offset_error() {
    let root = temp_root("coordinator-pins");
    let partition = PartitionId(10);
    let (end, bases) = seed(&root, partition, 12, 0).await;
    let visibility = Arc::new(InMemoryVisibility::new());
    visibility.advance(partition, end);
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = ConsumerCoordinator::open(
        &root,
        seg_config(),
        visibility,
        ConsumerConfig::default(),
        clock.clone(),
        None,
    )
    .await
    .unwrap();
    let group = GroupId::new("g").unwrap();
    let joined = coordinator.join(&group, partition).await.unwrap();
    let pins = coordinator.consumer_pins(partition).await;
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].committed, LogOffset::ZERO);
    assert!(pins[0].session_active);

    let delivered = coordinator
        .fetch(&group, partition, joined.generation, 100)
        .await
        .unwrap();
    for record in &delivered {
        coordinator
            .ack(
                &group,
                partition,
                joined.generation,
                record.delivery_id,
                record.offset,
            )
            .await
            .unwrap();
    }
    let pins = coordinator.consumer_pins(partition).await;
    assert_eq!(pins[0].committed, end);
    coordinator
        .release_session(&group, partition, joined.generation)
        .await
        .unwrap();
    let _ = bases;

    let root2 = temp_root("coordinator-expired");
    let (end2, _) = seed(&root2, partition, 12, 0).await;
    let visibility2 = Arc::new(InMemoryVisibility::new());
    visibility2.advance(partition, end2);
    let clock2 = Arc::new(ManualClock::new(0));
    let coordinator2 = ConsumerCoordinator::open(
        &root2,
        seg_config(),
        visibility2,
        ConsumerConfig::default(),
        clock2.clone(),
        None,
    )
    .await
    .unwrap();
    let joined2 = coordinator2.join(&group, partition).await.unwrap();
    coordinator2
        .release_session(&group, partition, joined2.generation)
        .await
        .unwrap();
    clock2.advance(10_000);
    enforce_retention(
        &root2,
        partition,
        seg_config(),
        &RetentionPolicy {
            max_bytes_per_partition: Some(1),
            group_expiry: Some(Duration::from_secs(1)),
            ..RetentionPolicy::default()
        },
        end2,
        &[ConsumerPinInput {
            group: "g".to_string(),
            committed: LogOffset::ZERO,
            reliable: true,
            session_active: false,
            last_activity_ms: 0,
        }],
        SystemTime::now(),
        clock2.now_ms(),
        RetentionFaults::default(),
    )
    .await
    .unwrap();
    let rejoined = coordinator2.join(&group, partition).await.unwrap();
    let error = coordinator2
        .fetch(&group, partition, rejoined.generation, 10)
        .await
        .unwrap_err();
    match error {
        chronos_mq::consumer_coordinator::CoordinatorError::OffsetExpired {
            offset, start, ..
        } => {
            assert_eq!(offset, LogOffset::ZERO);
            assert!(start.0 > 0);
        }
        other => panic!("unexpected error: {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_dir_all(&root2);
}
