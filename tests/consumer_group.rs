use qune::commit::{DurableVisibility, IngressMessage};
use qune::consumer::{GroupId, InMemoryVisibility};
use qune::consumer_coordinator::{
    ConsumerConfig, ConsumerCoordinator, CoordinatorError, ManualClock, MemberId,
};
use qune::dispatcher::{spawn_dispatcher_v2, DispatcherConfig};
use qune::netproto::{
    encode_heartbeat_frame, encode_join_group_v2, encode_leave_group, read_v2_frame, DELIVERY_OK,
    DELIVERY_STALE_SESSION, OP_HEARTBEAT_RESPONSE, OP_JOIN_GROUP_V2_RESPONSE,
    OP_LEAVE_GROUP_RESPONSE,
};
use qune::server::{run_server_with_config, ServerConfig, V2Broker};
use qune::storage::{PartitionId, SegmentConfig, SegmentedLog};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!("qune-group-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn seg_config() -> SegmentConfig {
    SegmentConfig {
        max_segment_size: 4096,
        max_segment_age: None,
        max_record_size: 8192,
    }
}

fn group_config() -> ConsumerConfig {
    ConsumerConfig {
        ack_timeout_ms: 60_000,
        member_lease_ms: 1000,
        ..ConsumerConfig::default()
    }
}

async fn seed_partition(
    root: &std::path::Path,
    partition: PartitionId,
    count: u64,
    seq_start: u64,
    visibility: &InMemoryVisibility,
) {
    let mut log = SegmentedLog::open(root, partition, seg_config())
        .await
        .unwrap();
    for i in 0..count {
        log.append(seq_start + i, b"key", format!("value-{i}").as_bytes())
            .await
            .unwrap();
    }
    log.sync_active().await.unwrap();
    visibility.advance(partition, qune::storage::LogOffset(count));
}

async fn open_coordinator(
    root: &std::path::Path,
    visibility: Arc<InMemoryVisibility>,
    clock: Arc<ManualClock>,
) -> ConsumerCoordinator {
    ConsumerCoordinator::open(root, seg_config(), visibility, group_config(), clock, None)
        .await
        .unwrap()
}

fn group(name: &str) -> GroupId {
    GroupId::new(name).unwrap()
}

fn member(name: &str) -> MemberId {
    MemberId::new(name).unwrap()
}

fn partitions(ids: &[u32]) -> Vec<PartitionId> {
    ids.iter().map(|id| PartitionId(*id)).collect()
}

#[tokio::test]
async fn two_members_get_disjoint_complete_assignment() {
    let root = temp_root("assignment");
    let visibility = Arc::new(InMemoryVisibility::new());
    for p in 0..4u32 {
        seed_partition(&root, PartitionId(p), 1, u64::from(p) * 10, &visibility).await;
    }
    let coordinator = open_coordinator(&root, visibility, Arc::new(ManualClock::new(0))).await;
    let a = coordinator
        .join_group(&group("g"), &member("member-a"), &partitions(&[0, 1, 2, 3]))
        .await
        .unwrap();
    assert_eq!(a.owned.len(), 4);
    let b = coordinator
        .join_group(&group("g"), &member("member-b"), &partitions(&[0, 1, 2, 3]))
        .await
        .unwrap();
    assert!(b.epoch > a.epoch);
    assert_eq!(b.owned.len(), 2);
    let members = coordinator.group_members(&group("g")).await;
    assert_eq!(members.len(), 2);
    let mut all: Vec<u32> = members
        .iter()
        .flat_map(|m| m.owned.iter().map(|p| p.0))
        .collect();
    all.sort_unstable();
    assert_eq!(all, vec![0, 1, 2, 3]);
    let hb = coordinator
        .heartbeat(&group("g"), &member("member-a"), b.epoch)
        .await
        .unwrap();
    assert_eq!(hb.owned.len(), 2);
    let stale = coordinator
        .heartbeat(&group("g"), &member("member-a"), a.epoch)
        .await
        .unwrap_err();
    assert!(matches!(stale, CoordinatorError::StaleSession));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn rebalance_fences_stale_generation_and_preserves_progress() {
    let root = temp_root("rebalance-fencing");
    let visibility = Arc::new(InMemoryVisibility::new());
    seed_partition(&root, PartitionId(0), 3, 0, &visibility).await;
    let coordinator = open_coordinator(&root, visibility, Arc::new(ManualClock::new(0))).await;
    let a = coordinator
        .join_group(&group("g"), &member("member-a"), &partitions(&[0]))
        .await
        .unwrap();
    let (p0, gen_a) = a.owned[0];
    let delivered = coordinator.fetch(&group("g"), p0, gen_a, 3).await.unwrap();
    coordinator
        .ack(
            &group("g"),
            p0,
            gen_a,
            delivered[0].delivery_id,
            delivered[0].offset,
        )
        .await
        .unwrap();
    coordinator
        .leave_group(&group("g"), &member("member-a"), a.epoch)
        .await
        .unwrap();
    let b = coordinator
        .join_group(&group("g"), &member("member-b"), &partitions(&[0]))
        .await
        .unwrap();
    let (_p0_b, gen_b) = b
        .owned
        .iter()
        .copied()
        .find(|(p, _)| *p == p0)
        .expect("member-b should own partition 0 after rebalance ordering");
    let stale = coordinator
        .ack(
            &group("g"),
            p0,
            gen_a,
            delivered[1].delivery_id,
            delivered[1].offset,
        )
        .await
        .unwrap_err();
    assert!(matches!(stale, CoordinatorError::StaleSession));
    let redelivered = coordinator.fetch(&group("g"), p0, gen_b, 10).await.unwrap();
    assert_eq!(redelivered[0].offset, qune::storage::LogOffset(1));
    assert_eq!(redelivered[0].attempt, 2);
    assert_eq!(
        coordinator.committed_offset(&group("g"), p0).await.unwrap(),
        qune::storage::LogOffset(1)
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn leave_and_lease_expiry_reassign_partitions() {
    let root = temp_root("leave-expiry");
    let visibility = Arc::new(InMemoryVisibility::new());
    seed_partition(&root, PartitionId(0), 1, 0, &visibility).await;
    seed_partition(&root, PartitionId(1), 1, 10, &visibility).await;
    let clock = Arc::new(ManualClock::new(0));
    let coordinator = open_coordinator(&root, visibility, clock.clone()).await;
    let a = coordinator
        .join_group(&group("g"), &member("member-a"), &partitions(&[0, 1]))
        .await
        .unwrap();
    coordinator
        .join_group(&group("g"), &member("member-b"), &partitions(&[0, 1]))
        .await
        .unwrap();
    let members = coordinator.group_members(&group("g")).await;
    let b_epoch = coordinator
        .heartbeat(&group("g"), &member("member-b"), a.epoch + 1)
        .await
        .unwrap()
        .epoch;
    let _ = members;
    coordinator
        .leave_group(&group("g"), &member("member-a"), b_epoch)
        .await
        .unwrap();
    let members = coordinator.group_members(&group("g")).await;
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].owned.len(), 2);
    clock.advance(2000);
    let c = coordinator
        .join_group(&group("g"), &member("member-c"), &partitions(&[0, 1]))
        .await
        .unwrap();
    assert_eq!(c.owned.len(), 2);
    let members = coordinator.group_members(&group("g")).await;
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].member_id, member("member-c"));
    let stale = coordinator
        .heartbeat(&group("g"), &member("member-b"), c.epoch)
        .await
        .unwrap_err();
    assert!(matches!(stale, CoordinatorError::StaleSession));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn concurrent_joins_produce_disjoint_assignment() {
    let root = temp_root("concurrent-joins");
    let visibility = Arc::new(InMemoryVisibility::new());
    for p in 0..4u32 {
        seed_partition(&root, PartitionId(p), 1, u64::from(p) * 10, &visibility).await;
    }
    let coordinator =
        Arc::new(open_coordinator(&root, visibility, Arc::new(ManualClock::new(0))).await);
    let mut handles = Vec::new();
    for name in ["member-a", "member-b", "member-c"] {
        let coordinator = coordinator.clone();
        handles.push(tokio::spawn(async move {
            coordinator
                .join_group(&group("g"), &member(name), &partitions(&[0, 1, 2, 3]))
                .await
        }));
    }
    for handle in handles {
        handle.await.unwrap().unwrap();
    }
    let members = coordinator.group_members(&group("g")).await;
    let mut all: Vec<u32> = members
        .iter()
        .flat_map(|m| m.owned.iter().map(|p| p.0))
        .collect();
    all.sort_unstable();
    assert_eq!(all, vec![0, 1, 2, 3]);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn restart_preserves_membership_epoch_and_fencing() {
    let root = temp_root("restart-membership");
    let visibility = Arc::new(InMemoryVisibility::new());
    seed_partition(&root, PartitionId(0), 2, 0, &visibility).await;
    let clock = Arc::new(ManualClock::new(0));
    {
        let coordinator = open_coordinator(&root, visibility.clone(), clock.clone()).await;
        coordinator
            .join_group(&group("g"), &member("member-a"), &partitions(&[0]))
            .await
            .unwrap();
    }
    let restarted = open_coordinator(&root, visibility, clock).await;
    let members = restarted.group_members(&group("g")).await;
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].owned, partitions(&[0]));
    let epoch = members[0].epoch;
    let hb = restarted
        .heartbeat(&group("g"), &member("member-a"), epoch)
        .await
        .unwrap();
    assert_eq!(hb.owned.len(), 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn membership_survives_compaction_and_restart() {
    let root = temp_root("membership-compaction");
    let visibility = Arc::new(InMemoryVisibility::new());
    seed_partition(&root, PartitionId(0), 1, 0, &visibility).await;
    seed_partition(&root, PartitionId(1), 1, 10, &visibility).await;
    let clock = Arc::new(ManualClock::new(0));
    let config = ConsumerConfig {
        journal_compact_bytes: 128,
        ..group_config()
    };
    {
        let coordinator = ConsumerCoordinator::open(
            &root,
            seg_config(),
            visibility.clone(),
            config,
            clock.clone(),
            None,
        )
        .await
        .unwrap();
        coordinator
            .join_group(&group("g"), &member("member-a"), &partitions(&[0, 1]))
            .await
            .unwrap();
        coordinator
            .join_group(&group("g"), &member("member-b"), &partitions(&[0, 1]))
            .await
            .unwrap();
    }
    let restarted = ConsumerCoordinator::open(
        &root,
        seg_config(),
        visibility,
        ConsumerConfig {
            journal_compact_bytes: 128,
            ..group_config()
        },
        clock,
        None,
    )
    .await
    .unwrap();
    let members = restarted.group_members(&group("g")).await;
    assert_eq!(members.len(), 2);
    let mut all: Vec<u32> = members
        .iter()
        .flat_map(|m| m.owned.iter().map(|p| p.0))
        .collect();
    all.sort_unstable();
    assert_eq!(all, vec![0, 1]);
    let epoch = members[0].epoch;
    assert!(epoch >= 2);
    let hb = restarted
        .heartbeat(&group("g"), &member("member-a"), epoch)
        .await
        .unwrap();
    assert!(!hb.owned.is_empty());
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn retention_respects_pins_while_rebalancing() {
    let root = temp_root("retention-rebalance");
    let visibility = Arc::new(InMemoryVisibility::new());
    let small = SegmentConfig {
        max_segment_size: 128,
        max_segment_age: None,
        max_record_size: 8192,
    };
    for p in 0..2u32 {
        let partition = PartitionId(p);
        let mut log = SegmentedLog::open(&root, partition, small).await.unwrap();
        for i in 0..6u64 {
            log.append(
                u64::from(p) * 100 + i,
                b"key",
                format!("value-{i}").as_bytes(),
            )
            .await
            .unwrap();
        }
        log.sync_active().await.unwrap();
        visibility.advance(partition, qune::storage::LogOffset(6));
    }
    let coordinator = open_coordinator(&root, visibility, Arc::new(ManualClock::new(0))).await;
    let a = coordinator
        .join_group(&group("g"), &member("member-a"), &partitions(&[0, 1]))
        .await
        .unwrap();
    for (partition, generation) in &a.owned {
        let delivered = coordinator
            .fetch(&group("g"), *partition, *generation, 2)
            .await
            .unwrap();
        for record in &delivered {
            coordinator
                .ack(
                    &group("g"),
                    *partition,
                    *generation,
                    record.delivery_id,
                    record.offset,
                )
                .await
                .unwrap();
        }
    }
    coordinator
        .leave_group(&group("g"), &member("member-a"), a.epoch)
        .await
        .unwrap();
    coordinator
        .join_group(&group("g"), &member("member-b"), &partitions(&[0, 1]))
        .await
        .unwrap();
    let pins: Vec<qune::retention::ConsumerPinInput> = coordinator
        .consumer_pins(PartitionId(0))
        .await
        .into_iter()
        .map(|pin| qune::retention::ConsumerPinInput {
            group: pin.group.as_str().to_string(),
            committed: pin.committed,
            reliable: true,
            session_active: pin.session_active,
            last_activity_ms: pin.last_activity_ms,
        })
        .collect();
    assert_eq!(pins[0].committed, qune::storage::LogOffset(2));
    assert!(pins
        .iter()
        .all(|pin| pin.committed == qune::storage::LogOffset(2)));
    let report = qune::retention::enforce_retention(
        &root,
        PartitionId(0),
        seg_config(),
        &qune::retention::RetentionPolicy {
            max_bytes_per_partition: Some(1),
            ..Default::default()
        },
        qune::storage::LogOffset(6),
        &pins,
        std::time::SystemTime::now() + Duration::from_secs(3600),
        0,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        qune::storage::retained_start(&root, PartitionId(0))
            .await
            .unwrap(),
        qune::storage::LogOffset::ZERO.min(report.retained_start)
    );
    assert!(report.retained_start.0 <= 2);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn independent_groups_do_not_interfere() {
    let root = temp_root("independent-groups");
    let visibility = Arc::new(InMemoryVisibility::new());
    seed_partition(&root, PartitionId(0), 1, 0, &visibility).await;
    let coordinator = open_coordinator(&root, visibility, Arc::new(ManualClock::new(0))).await;
    coordinator
        .join_group(&group("g1"), &member("member-a"), &partitions(&[0]))
        .await
        .unwrap();
    coordinator
        .join_group(&group("g2"), &member("member-a"), &partitions(&[0]))
        .await
        .unwrap();
    assert_eq!(coordinator.group_members(&group("g1")).await.len(), 1);
    assert_eq!(coordinator.group_members(&group("g2")).await.len(), 1);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn legacy_join_fences_group_member() {
    let root = temp_root("legacy-fences");
    let visibility = Arc::new(InMemoryVisibility::new());
    seed_partition(&root, PartitionId(0), 1, 0, &visibility).await;
    let coordinator = open_coordinator(&root, visibility, Arc::new(ManualClock::new(0))).await;
    let joined = coordinator
        .join_group(&group("g"), &member("member-a"), &partitions(&[0]))
        .await
        .unwrap();
    let gen_member = joined.owned[0].1;
    let legacy = coordinator.join(&group("g"), PartitionId(0)).await.unwrap();
    assert!(legacy.generation > gen_member);
    let fetched = coordinator
        .fetch(&group("g"), PartitionId(0), gen_member, 1)
        .await
        .unwrap_err();
    assert!(matches!(fetched, CoordinatorError::StaleSession));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn partition_count_change_on_existing_data_fails_closed() {
    let root = temp_root("partition-count");
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(8);
    let config1 = DispatcherConfig {
        replication: None,
        storage_root: root.clone(),
        lane_count: 1,
        lane_capacity: 4,
        segment_config: seg_config(),
        reorder_capacity: 8,
        completion_capacity: 4,
        ..DispatcherConfig::default()
    };
    let handle =
        spawn_dispatcher_v2(ingress_rx, config1, Arc::new(DurableVisibility::new())).unwrap();
    drop(ingress_tx);
    handle.await.unwrap().unwrap();

    let (_tx2, ingress_rx2) = mpsc::channel::<IngressMessage>(8);
    let config2 = DispatcherConfig {
        replication: None,
        storage_root: root.clone(),
        lane_count: 2,
        lane_capacity: 4,
        segment_config: seg_config(),
        reorder_capacity: 8,
        completion_capacity: 4,
        ..DispatcherConfig::default()
    };
    let handle2 =
        spawn_dispatcher_v2(ingress_rx2, config2, Arc::new(DurableVisibility::new())).unwrap();
    let result = handle2.await.unwrap();
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("partition count changed"),
        "unexpected error: {err}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn group_protocol_over_tcp_assigns_and_fences() {
    let root = temp_root("group-tcp");
    let visibility = Arc::new(DurableVisibility::new());
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(64);
    let (legacy_tx, _legacy_rx) = mpsc::channel::<qune::frame::RawMessage>(64);
    let mut dispatcher = spawn_dispatcher_v2(
        ingress_rx,
        DispatcherConfig {
            replication: None,
            storage_root: root.clone(),
            lane_count: 1,
            lane_capacity: 8,
            segment_config: seg_config(),
            reorder_capacity: 16,
            completion_capacity: 8,
            ..DispatcherConfig::default()
        },
        visibility.clone(),
    )
    .unwrap();
    let broker_ingress = ingress_tx.clone();
    let coordinator = Arc::new(
        ConsumerCoordinator::open(
            &root,
            seg_config(),
            visibility.clone() as Arc<dyn qune::consumer::VisibilityBoundary>,
            group_config(),
            Arc::new(ManualClock::new(0)),
            None,
        )
        .await
        .unwrap(),
    );
    let coordinator_probe = coordinator.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server = tokio::spawn(run_server_with_config(
        listener,
        legacy_tx,
        ServerConfig {
            v2: Some(V2Broker {
                cluster: None,
                ingress_tx,
                storage_root: root.clone(),
                segment_config: seg_config(),
                visibility: visibility.clone(),
                lane_count: 1,
                health: None,
                coordinator: Some(coordinator),
            }),
            ..ServerConfig::default()
        },
        shutdown_rx,
    ));
    let stream = TcpStream::connect(addr).await.unwrap();
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    write_half
        .write_all(&encode_join_group_v2(1, "member-a", "g"))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut reader))
        .await
        .unwrap()
        .unwrap()
        .expect("closed");
    assert_eq!(frame.opcode, OP_JOIN_GROUP_V2_RESPONSE);
    let (epoch, owned, status) = qune::netproto::parse_group_response(&frame.body).unwrap();
    assert_eq!(status, DELIVERY_OK);
    assert_eq!(owned, vec![0]);
    write_half
        .write_all(&encode_heartbeat_frame(epoch, "member-a", "g"))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut reader))
        .await
        .unwrap()
        .unwrap()
        .expect("closed");
    assert_eq!(frame.opcode, OP_HEARTBEAT_RESPONSE);
    let (_, _, status) = qune::netproto::parse_group_response(&frame.body).unwrap();
    assert_eq!(status, DELIVERY_OK);
    write_half
        .write_all(&encode_leave_group(epoch, "member-a", "g"))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut reader))
        .await
        .unwrap()
        .unwrap()
        .expect("closed");
    assert_eq!(frame.opcode, OP_LEAVE_GROUP_RESPONSE);
    write_half
        .write_all(&encode_heartbeat_frame(epoch, "member-a", "g"))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut reader))
        .await
        .unwrap()
        .unwrap()
        .expect("closed");
    let (_, _, status) = qune::netproto::parse_group_response(&frame.body).unwrap();
    assert_eq!(status, DELIVERY_STALE_SESSION);
    drop(write_half);

    let stream2 = TcpStream::connect(addr).await.unwrap();
    let (read_half2, mut write_half2) = stream2.into_split();
    let mut reader2 = BufReader::new(read_half2);
    write_half2
        .write_all(&encode_join_group_v2(1, "member-z", "g"))
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut reader2))
        .await
        .unwrap()
        .unwrap()
        .expect("closed");
    let (_, _, status) = qune::netproto::parse_group_response(&frame.body).unwrap();
    assert_eq!(status, DELIVERY_OK);
    assert_eq!(coordinator_probe.group_members(&group("g")).await.len(), 1);
    drop(write_half2);
    drop(reader2);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if coordinator_probe
            .group_members(&group("g"))
            .await
            .is_empty()
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "disconnect did not leave group"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(10), server).await;
    drop(broker_ingress);
    let _ = tokio::time::timeout(Duration::from_secs(10), &mut dispatcher).await;
    let _ = std::fs::remove_dir_all(&root);
}
