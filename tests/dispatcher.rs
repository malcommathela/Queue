use qune::commit::{CommitConfig, DurableVisibility, JournalEntry, ENTRY_BYTES};
use qune::consumer::{GroupId, GroupReader, VisibilityBoundary};
use qune::dispatcher::{
    lane_for_key, spawn_dispatcher, spawn_dispatcher_with_acks, DispatcherConfig,
};
use qune::frame::RawMessage;
use qune::storage::{LogOffset, LogReader, PartitionId, SegmentConfig, SegmentedLog, StoredRecord};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root =
        std::env::temp_dir().join(format!("qune-dispatcher-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

async fn read_lane(root: &std::path::Path, lane: u32) -> Vec<StoredRecord> {
    let config = SegmentConfig {
        max_segment_size: 4096,
        max_segment_age: None,
        max_record_size: 8192,
    };
    let mut reader = LogReader::open(root, PartitionId(lane), config, LogOffset::ZERO)
        .await
        .unwrap();
    let mut records = Vec::new();
    while let Some(record) = reader.next_record().await.unwrap() {
        records.push(record);
    }
    records
}

#[test]
fn same_key_same_lane() {
    for lane_count in [1usize, 2, 4, 17] {
        assert_eq!(
            lane_for_key(b"alpha", lane_count),
            lane_for_key(b"alpha", lane_count)
        );
        assert!(lane_for_key(b"alpha", lane_count) < lane_count);
        assert_eq!(lane_for_key(b"", lane_count), lane_for_key(b"", lane_count));
    }
}

#[test]
fn zero_lanes_rejected() {
    let root = temp_root("zero");
    let (_tx, rx) = mpsc::channel(1);
    assert!(spawn_dispatcher(
        rx,
        DispatcherConfig {
            replication: None,
            lane_count: 0,
            lane_capacity: 1,
            storage_root: root.clone(),
            segment_config: SegmentConfig::default(),
            reorder_capacity: 4,
            completion_capacity: 4,
            commit: CommitConfig::default(),
            lane_batch: qune::batching::BatchPolicy::default(),
            metrics: None,
        },
        Arc::new(DurableVisibility::new()),
    )
    .is_err());
    let (_tx, rx) = mpsc::channel(1);
    assert!(spawn_dispatcher(
        rx,
        DispatcherConfig {
            replication: None,
            lane_count: 1,
            lane_capacity: 0,
            storage_root: root,
            segment_config: SegmentConfig::default(),
            reorder_capacity: 4,
            completion_capacity: 4,
            commit: CommitConfig::default(),
            lane_batch: qune::batching::BatchPolicy::default(),
            metrics: None,
        },
        Arc::new(DurableVisibility::new()),
    )
    .is_err());
}

#[tokio::test]
async fn sequences_are_contiguous_and_per_key_order_preserved_in_storage() {
    let root = temp_root("sequences");
    let (tx, rx) = mpsc::channel(64);
    let visibility = Arc::new(DurableVisibility::new());
    let handle = spawn_dispatcher(
        rx,
        DispatcherConfig {
            replication: None,
            lane_count: 4,
            lane_capacity: 8,
            storage_root: root.clone(),
            segment_config: SegmentConfig {
                max_segment_size: 4096,
                max_segment_age: None,
                max_record_size: 8192,
            },
            reorder_capacity: 4,
            completion_capacity: 4,
            commit: CommitConfig::default(),
            lane_batch: qune::batching::BatchPolicy::default(),
            metrics: None,
        },
        visibility.clone(),
    )
    .unwrap();
    for i in 0..40u32 {
        let key = format!("key-{}", i % 5);
        tx.send(RawMessage {
            key: key.as_bytes().to_vec(),
            value: i.to_be_bytes().to_vec(),
        })
        .await
        .unwrap();
    }
    drop(tx);
    let outcomes = handle.await.unwrap().unwrap();
    assert_eq!(outcomes.iter().map(|o| o.records_appended).sum::<u64>(), 40);
    let mut lanes: Vec<Vec<StoredRecord>> = Vec::new();
    for lane in 0..4u32 {
        lanes.push(read_lane(&root, lane).await);
    }
    for (lane_idx, (outcome, lane_records)) in outcomes.iter().zip(&lanes).enumerate() {
        assert_eq!(outcome.partition, PartitionId(lane_idx as u32));
        assert_eq!(outcome.end_offset, LogOffset(lane_records.len() as u64));
        assert_eq!(outcome.records_appended, lane_records.len() as u64);
    }
    let total: usize = lanes.iter().map(Vec::len).sum();
    assert_eq!(total, 40);
    let mut sequences: Vec<u64> = lanes
        .iter()
        .flat_map(|lane| lane.iter().map(|r| r.producer_sequence))
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (0..40).collect::<Vec<u64>>());
    for lane in &lanes {
        assert!(lane
            .windows(2)
            .all(|w| w[0].producer_sequence < w[1].producer_sequence));
        assert!(lane.windows(2).all(|w| w[0].offset.0 + 1 == w[1].offset.0));
    }
    for k in 0..5u32 {
        let key = format!("key-{k}");
        let mut values = Vec::new();
        for lane in &lanes {
            for record in lane.iter().filter(|r| r.key == key.as_bytes()) {
                values.push(u32::from_be_bytes(record.value.clone().try_into().unwrap()));
            }
        }
        values.sort_unstable();
        let expected: Vec<u32> = (0..40).filter(|i| i % 5 == k).collect();
        assert_eq!(values, expected);
    }
    for (lane_idx, lane) in lanes.iter().enumerate() {
        for record in lane {
            assert_eq!(lane_for_key(&record.key, lanes.len()), lane_idx);
        }
    }
    assert_eq!(
        visibility.visible_end(PartitionId(0)).0,
        lanes[0].len() as u64
    );
    let _ = std::fs::remove_dir_all(&root);
}

fn test_config(root: PathBuf) -> DispatcherConfig {
    DispatcherConfig {
        replication: None,
        lane_count: 4,
        lane_capacity: 8,
        storage_root: root,
        segment_config: SegmentConfig {
            max_segment_size: 4096,
            max_segment_age: None,
            max_record_size: 8192,
        },
        reorder_capacity: 2,
        completion_capacity: 4,
        commit: CommitConfig::default(),
        lane_batch: qune::batching::BatchPolicy::default(),
        metrics: None,
    }
}

async fn run_dispatcher_with(
    root: PathBuf,
    visibility: Arc<DurableVisibility>,
    messages: Vec<RawMessage>,
) -> Vec<qune::dispatcher::LaneOutcome> {
    let (tx, rx) = mpsc::channel(64);
    let handle = spawn_dispatcher(rx, test_config(root), visibility).unwrap();
    for message in messages {
        tx.send(message).await.unwrap();
    }
    drop(tx);
    handle.await.unwrap().unwrap()
}

#[tokio::test]
async fn restart_recovers_visibility_sequences_and_readability() {
    let root = temp_root("restart");
    let seg_config = SegmentConfig {
        max_segment_size: 4096,
        max_segment_age: None,
        max_record_size: 8192,
    };
    let messages: Vec<RawMessage> = (0..6u32)
        .map(|i| RawMessage {
            key: format!("key-{}", i % 3).into_bytes(),
            value: i.to_be_bytes().to_vec(),
        })
        .collect();
    let outcomes1 =
        run_dispatcher_with(root.clone(), Arc::new(DurableVisibility::new()), messages).await;
    assert_eq!(outcomes1.iter().map(|o| o.records_appended).sum::<u64>(), 6);
    let mut lanes1: Vec<Vec<StoredRecord>> = Vec::new();
    for lane in 0..4u32 {
        lanes1.push(read_lane(&root, lane).await);
    }

    let visibility2 = Arc::new(DurableVisibility::new());
    let outcomes2 = run_dispatcher_with(root.clone(), visibility2.clone(), Vec::new()).await;
    assert_eq!(outcomes2.iter().map(|o| o.records_appended).sum::<u64>(), 0);
    for (lane_idx, outcome) in outcomes2.iter().enumerate() {
        assert_eq!(
            visibility2.visible_end(outcome.partition),
            LogOffset(lanes1[lane_idx].len() as u64)
        );
        assert_eq!(outcome.end_offset, LogOffset(lanes1[lane_idx].len() as u64));
    }
    for lane in 0..4u32 {
        let partition = PartitionId(lane);
        let mut reader = GroupReader::open(
            &root,
            GroupId::new("restart-check").unwrap(),
            partition,
            visibility2.clone(),
            seg_config,
        )
        .await
        .unwrap();
        let mut seen = Vec::new();
        while let Some(record) = reader.next_record().await.unwrap() {
            seen.push(record.producer_sequence);
        }
        let expected: Vec<u64> = lanes1[lane as usize]
            .iter()
            .map(|r| r.producer_sequence)
            .collect();
        assert_eq!(seen, expected);
    }

    let more: Vec<RawMessage> = (6..10u32)
        .map(|i| RawMessage {
            key: format!("key-{}", i % 3).into_bytes(),
            value: i.to_be_bytes().to_vec(),
        })
        .collect();
    let visibility3 = Arc::new(DurableVisibility::new());
    let outcomes3 = run_dispatcher_with(root.clone(), visibility3, more).await;
    assert_eq!(outcomes3.iter().map(|o| o.records_appended).sum::<u64>(), 4);
    let mut sequences: Vec<u64> = Vec::new();
    for lane in 0..4u32 {
        for record in read_lane(&root, lane).await {
            sequences.push(record.producer_sequence);
        }
    }
    sequences.sort_unstable();
    assert_eq!(sequences, (0..10).collect::<Vec<u64>>());
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn acked_records_survive_restart_and_sequences_continue() {
    let root = temp_root("acked-restart");
    let seg_config = SegmentConfig {
        max_segment_size: 4096,
        max_segment_age: None,
        max_record_size: 8192,
    };
    let visibility = Arc::new(DurableVisibility::new());
    let (ack_tx, mut ack_rx) = mpsc::channel(16);
    let (tx, rx) = mpsc::channel(16);
    let handle =
        spawn_dispatcher_with_acks(rx, test_config(root.clone()), visibility, ack_tx).unwrap();
    for i in 0..3u32 {
        tx.send(RawMessage {
            key: format!("ack-{i}").into_bytes(),
            value: vec![i as u8],
        })
        .await
        .unwrap();
    }
    for expected in 0..3u64 {
        let ack = tokio::time::timeout(std::time::Duration::from_secs(5), ack_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ack.sequence, expected);
    }
    drop(tx);
    handle.await.unwrap().unwrap();

    let visibility2 = Arc::new(DurableVisibility::new());
    run_dispatcher_with(root.clone(), visibility2.clone(), Vec::new()).await;
    assert_eq!(visibility2.watermark(), Some(2));
    let mut seen: Vec<u64> = Vec::new();
    for lane in 0..4u32 {
        let mut reader = GroupReader::open(
            &root,
            GroupId::new("ack-check").unwrap(),
            PartitionId(lane),
            visibility2.clone(),
            seg_config,
        )
        .await
        .unwrap();
        while let Some(record) = reader.next_record().await.unwrap() {
            seen.push(record.producer_sequence);
        }
    }
    seen.sort_unstable();
    assert_eq!(seen, vec![0, 1, 2]);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn uncommitted_lane_records_are_discarded_on_recovery() {
    let root = temp_root("orphan-records");
    let key = b"orphan-key";
    let partition = PartitionId(lane_for_key(key, 4) as u32);
    let seg_config = SegmentConfig {
        max_segment_size: 4096,
        max_segment_age: None,
        max_record_size: 8192,
    };
    {
        let mut log = SegmentedLog::open(&root, partition, seg_config)
            .await
            .unwrap();
        log.append(0, key, b"orphan").await.unwrap();
        log.sync_active().await.unwrap();
    }
    let visibility = Arc::new(DurableVisibility::new());
    run_dispatcher_with(root.clone(), visibility.clone(), Vec::new()).await;
    assert_eq!(visibility.visible_end(partition), LogOffset::ZERO);
    let records = read_lane(&root, partition.0).await;
    assert!(
        records.is_empty(),
        "orphan synced-but-unjournaled records must be truncated"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn journal_referencing_missing_lane_data_fails_startup() {
    let root = temp_root("journal-beyond-lane");
    {
        let bytes = qune::commit::encode_entry(&JournalEntry {
            sequence: 0,
            partition: PartitionId(0),
            offset: LogOffset(5),
            visible_end: LogOffset(6),
            producer: None,
        });
        tokio::fs::write(root.join("commit.journal"), &bytes)
            .await
            .unwrap();
    }
    let (_tx, rx) = mpsc::channel(4);
    let handle = spawn_dispatcher(
        rx,
        test_config(root.clone()),
        Arc::new(DurableVisibility::new()),
    )
    .unwrap();
    drop(_tx);
    let result = handle.await.unwrap();
    assert!(
        result.is_err(),
        "journal beyond lane data must fail startup"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn torn_journal_tail_excludes_last_record_on_recovery() {
    let root = temp_root("torn-journal");
    let key = b"torn-key";
    let partition = PartitionId(lane_for_key(key, 4) as u32);
    run_dispatcher_with(
        root.clone(),
        Arc::new(DurableVisibility::new()),
        vec![
            RawMessage {
                key: key.to_vec(),
                value: b"first".to_vec(),
            },
            RawMessage {
                key: key.to_vec(),
                value: b"second".to_vec(),
            },
        ],
    )
    .await;
    let journal_path = root.join("commit.journal");
    let len = tokio::fs::metadata(&journal_path).await.unwrap().len();
    assert_eq!(len, 2 * ENTRY_BYTES as u64);
    tokio::fs::OpenOptions::new()
        .write(true)
        .open(&journal_path)
        .await
        .unwrap()
        .set_len(len - 10)
        .await
        .unwrap();

    let visibility = Arc::new(DurableVisibility::new());
    run_dispatcher_with(root.clone(), visibility.clone(), Vec::new()).await;
    assert_eq!(visibility.watermark(), Some(0));
    assert_eq!(visibility.visible_end(partition), LogOffset(1));
    let records = read_lane(&root, partition.0).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].value, b"first");
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn storage_failure_propagates_from_dispatcher() {
    let root = temp_root("failure");
    let file_root = root.join("not-a-directory");
    std::fs::write(&file_root, b"blocker").unwrap();
    let (tx, rx) = mpsc::channel(4);
    let handle = spawn_dispatcher(
        rx,
        test_config(file_root),
        Arc::new(DurableVisibility::new()),
    )
    .unwrap();
    tx.send(RawMessage {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    })
    .await
    .unwrap();
    drop(tx);
    let result = handle.await.unwrap();
    assert!(
        result.is_err(),
        "lane storage failure must propagate, got {result:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}
