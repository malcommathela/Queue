use chronos_mq::consumer::{GroupId, GroupReader, InMemoryVisibility, VisibilityBoundary};
use chronos_mq::storage::{LogOffset, PartitionId, SegmentConfig, SegmentedLog, StorageError};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "chronos-consumer-{name}-{}-{n}",
        std::process::id()
    ));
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

async fn append_records(
    root: &std::path::Path,
    partition: PartitionId,
    count: u64,
    seq_start: u64,
) -> Arc<InMemoryVisibility> {
    let visibility = Arc::new(InMemoryVisibility::new());
    let mut log = SegmentedLog::open(root, partition, config()).await.unwrap();
    for i in 0..count {
        log.append(seq_start + i, b"key", format!("value-{i}").as_bytes())
            .await
            .unwrap();
    }
    visibility.advance(partition, LogOffset(count));
    visibility
}

#[tokio::test]
async fn groups_independently_consume_same_partition() {
    let root = temp_root("independent");
    let partition = PartitionId(1);
    let visibility = append_records(&root, partition, 3, 0).await;
    let mut first = GroupReader::open(
        &root,
        GroupId::new("group-a").unwrap(),
        partition,
        visibility.clone(),
        config(),
    )
    .await
    .unwrap();
    let mut second = GroupReader::open(
        &root,
        GroupId::new("group-b").unwrap(),
        partition,
        visibility.clone(),
        config(),
    )
    .await
    .unwrap();
    let a1 = first.next_record().await.unwrap().unwrap();
    first.commit_through(&a1).await.unwrap();
    for expected in 0..3u64 {
        let record = second.next_record().await.unwrap().unwrap();
        assert_eq!(record.offset, LogOffset(expected));
    }
    assert!(second.next_record().await.unwrap().is_none());
    assert_eq!(first.committed_offset(), LogOffset(1));
    assert_eq!(second.committed_offset(), LogOffset::ZERO);
    let a2 = first.next_record().await.unwrap().unwrap();
    assert_eq!(a2.offset, LogOffset(1));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn uncommitted_records_replay_after_restart() {
    let root = temp_root("replay");
    let partition = PartitionId(0);
    let visibility = append_records(&root, partition, 3, 10).await;
    let group = GroupId::new("replayers").unwrap();
    {
        let mut reader = GroupReader::open(
            &root,
            group.clone(),
            partition,
            visibility.clone(),
            config(),
        )
        .await
        .unwrap();
        let r0 = reader.next_record().await.unwrap().unwrap();
        reader.commit_through(&r0).await.unwrap();
        let _r1 = reader.next_record().await.unwrap().unwrap();
        let _r2 = reader.next_record().await.unwrap().unwrap();
    }
    let mut restarted = GroupReader::open(&root, group, partition, visibility, config())
        .await
        .unwrap();
    assert_eq!(restarted.committed_offset(), LogOffset(1));
    let replayed = restarted.next_record().await.unwrap().unwrap();
    assert_eq!(
        replayed.offset,
        LogOffset(1),
        "uncommitted record must be redelivered"
    );
    assert_eq!(replayed.producer_sequence, 11);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn committed_offset_persists_across_restart() {
    let root = temp_root("persist");
    let partition = PartitionId(2);
    let visibility = append_records(&root, partition, 4, 0).await;
    let group = GroupId::new("durable-group").unwrap();
    {
        let mut reader = GroupReader::open(
            &root,
            group.clone(),
            partition,
            visibility.clone(),
            config(),
        )
        .await
        .unwrap();
        while let Some(record) = reader.next_record().await.unwrap() {
            reader.commit_through(&record).await.unwrap();
        }
        assert_eq!(reader.committed_offset(), LogOffset(4));
        assert_eq!(reader.lag(), LogOffset::ZERO);
    }
    let mut reader = GroupReader::open(&root, group, partition, visibility, config())
        .await
        .unwrap();
    assert_eq!(reader.committed_offset(), LogOffset(4));
    assert!(reader.next_record().await.unwrap().is_none());
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn visibility_watermark_gates_delivery() {
    let root = temp_root("visibility");
    let partition = PartitionId(3);
    let visibility = Arc::new(InMemoryVisibility::new());
    {
        let mut log = SegmentedLog::open(&root, partition, config())
            .await
            .unwrap();
        for i in 0..3u64 {
            log.append(i, b"k", b"v").await.unwrap();
        }
    }
    let mut reader = GroupReader::open(
        &root,
        GroupId::new("gated").unwrap(),
        partition,
        visibility.clone(),
        config(),
    )
    .await
    .unwrap();
    assert!(
        reader.next_record().await.unwrap().is_none(),
        "nothing visible at watermark 0"
    );
    visibility.advance(partition, LogOffset(2));
    assert_eq!(
        reader.next_record().await.unwrap().unwrap().offset,
        LogOffset(0)
    );
    assert_eq!(
        reader.next_record().await.unwrap().unwrap().offset,
        LogOffset(1)
    );
    assert!(
        reader.next_record().await.unwrap().is_none(),
        "record 2 beyond watermark must not be exposed"
    );
    visibility.advance(partition, LogOffset(3));
    assert_eq!(
        reader.next_record().await.unwrap().unwrap().offset,
        LogOffset(2)
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn commit_regression_and_beyond_delivered_rejected() {
    let root = temp_root("commit-validation");
    let partition = PartitionId(4);
    let visibility = append_records(&root, partition, 3, 0).await;
    let mut reader = GroupReader::open(
        &root,
        GroupId::new("strict").unwrap(),
        partition,
        visibility,
        config(),
    )
    .await
    .unwrap();
    let err = reader.commit(LogOffset(1)).await.unwrap_err();
    assert!(matches!(err, StorageError::OffsetBeyondDelivered { .. }));
    let r0 = reader.next_record().await.unwrap().unwrap();
    reader.commit_through(&r0).await.unwrap();
    let err = reader.commit(LogOffset::ZERO).await.unwrap_err();
    assert!(matches!(err, StorageError::OffsetRegression { .. }));
    reader.commit(LogOffset(1)).await.unwrap();
    assert_eq!(reader.committed_offset(), LogOffset(1));
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn group_id_validation() {
    for bad in [
        "",
        ".",
        "..",
        "../escape",
        "a/b",
        "a\\b",
        "with space",
        "with/slash",
        "semi;colon",
    ] {
        assert!(GroupId::new(bad).is_err(), "expected rejection of {bad:?}");
    }
    assert!(GroupId::new(&"x".repeat(65)).is_err());
    assert!(GroupId::new("valid-group_1.2").is_ok());
    assert!(GroupId::new(&"x".repeat(64)).is_ok());
}

#[tokio::test]
async fn corrupt_offset_file_is_error_not_silent_reset() {
    let root = temp_root("corrupt-offset");
    let partition = PartitionId(5);
    let visibility = append_records(&root, partition, 2, 0).await;
    let group = GroupId::new("victim").unwrap();
    {
        let mut reader = GroupReader::open(
            &root,
            group.clone(),
            partition,
            visibility.clone(),
            config(),
        )
        .await
        .unwrap();
        let r0 = reader.next_record().await.unwrap().unwrap();
        reader.commit_through(&r0).await.unwrap();
    }
    let path = root
        .join("offsets")
        .join("victim")
        .join("partition-000005.offset");
    let mut bytes = tokio::fs::read(&path).await.unwrap();
    bytes[3] ^= 0xFF;
    tokio::fs::write(&path, &bytes).await.unwrap();
    let err = match GroupReader::open(&root, group, partition, visibility, config()).await {
        Ok(_) => panic!("expected corrupt offset error"),
        Err(e) => e,
    };
    assert!(
        matches!(err, StorageError::Corruption { .. }),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn visibility_defaults_to_zero_and_never_regresses() {
    let visibility = InMemoryVisibility::new();
    assert_eq!(visibility.visible_end(PartitionId(9)), LogOffset::ZERO);
    visibility.advance(PartitionId(9), LogOffset(5));
    visibility.advance(PartitionId(9), LogOffset(2));
    assert_eq!(visibility.visible_end(PartitionId(9)), LogOffset(5));
    assert_eq!(visibility.visible_end(PartitionId(10)), LogOffset::ZERO);
}
