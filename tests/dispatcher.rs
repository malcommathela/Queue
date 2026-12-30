use chronos_mq::consumer::{GroupId, GroupReader, InMemoryVisibility, VisibilityBoundary};
use chronos_mq::dispatcher::{lane_for_key, spawn_dispatcher, DispatcherConfig};
use chronos_mq::frame::RawMessage;
use chronos_mq::storage::{LogOffset, LogReader, PartitionId, SegmentConfig, StoredRecord};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!(
        "chronos-dispatcher-{name}-{}-{n}",
        std::process::id()
    ));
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
            lane_count: 0,
            lane_capacity: 1,
            storage_root: root.clone(),
            segment_config: SegmentConfig::default(),
            reorder_capacity: 4,
            completion_capacity: 4,
        },
        Arc::new(InMemoryVisibility::new()),
    )
    .is_err());
    let (_tx, rx) = mpsc::channel(1);
    assert!(spawn_dispatcher(
        rx,
        DispatcherConfig {
            lane_count: 1,
            lane_capacity: 0,
            storage_root: root,
            segment_config: SegmentConfig::default(),
            reorder_capacity: 4,
            completion_capacity: 4,
        },
        Arc::new(InMemoryVisibility::new()),
    )
    .is_err());
}

#[tokio::test]
async fn sequences_are_contiguous_and_per_key_order_preserved_in_storage() {
    let root = temp_root("sequences");
    let (tx, rx) = mpsc::channel(64);
    let visibility = Arc::new(InMemoryVisibility::new());
    let handle = spawn_dispatcher(
        rx,
        DispatcherConfig {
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
    }
}

async fn run_dispatcher_with(
    root: PathBuf,
    visibility: Arc<InMemoryVisibility>,
    messages: Vec<RawMessage>,
) -> Vec<chronos_mq::dispatcher::LaneOutcome> {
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
        run_dispatcher_with(root.clone(), Arc::new(InMemoryVisibility::new()), messages).await;
    assert_eq!(outcomes1.iter().map(|o| o.records_appended).sum::<u64>(), 6);
    let mut lanes1: Vec<Vec<StoredRecord>> = Vec::new();
    for lane in 0..4u32 {
        lanes1.push(read_lane(&root, lane).await);
    }

    let visibility2 = Arc::new(InMemoryVisibility::new());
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
    let visibility3 = Arc::new(InMemoryVisibility::new());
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
async fn storage_failure_propagates_from_dispatcher() {
    let root = temp_root("failure");
    let file_root = root.join("not-a-directory");
    std::fs::write(&file_root, b"blocker").unwrap();
    let (tx, rx) = mpsc::channel(4);
    let handle = spawn_dispatcher(
        rx,
        test_config(file_root),
        Arc::new(InMemoryVisibility::new()),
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
