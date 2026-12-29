use chronos_mq::dispatcher::{lane_for_key, spawn_dispatcher, DispatcherConfig};
use chronos_mq::frame::RawMessage;
use tokio::sync::mpsc;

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
    let (_tx, rx) = mpsc::channel(1);
    assert!(spawn_dispatcher(
        rx,
        DispatcherConfig {
            lane_count: 0,
            lane_capacity: 1
        }
    )
    .is_err());
    let (_tx, rx) = mpsc::channel(1);
    assert!(spawn_dispatcher(
        rx,
        DispatcherConfig {
            lane_count: 1,
            lane_capacity: 0
        }
    )
    .is_err());
}

#[tokio::test]
async fn sequences_are_contiguous_and_per_key_order_preserved() {
    let (tx, rx) = mpsc::channel(64);
    let handle = spawn_dispatcher(
        rx,
        DispatcherConfig {
            lane_count: 4,
            lane_capacity: 8,
        },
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
    let lanes = handle.await.unwrap();
    let total: usize = lanes.iter().map(Vec::len).sum();
    assert_eq!(total, 40);
    let mut sequences: Vec<u64> = lanes
        .iter()
        .flat_map(|lane| lane.iter().map(|r| r.sequence))
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (0..40).collect::<Vec<u64>>());
    for lane in &lanes {
        assert!(lane.windows(2).all(|w| w[0].sequence < w[1].sequence));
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
    for record in lanes.iter().flatten() {
        assert_eq!(
            lane_for_key(&record.key, lanes.len()),
            lanes
                .iter()
                .position(|lane| lane.iter().any(|r| r.sequence == record.sequence))
                .unwrap()
        );
    }
}
