//! End-to-end integration test over real TCP using protocol v2:
//! producer acks only after durable commit, producer dedup, consumer fetch
//! (explicit replay + committed group offsets), broker restart persistence,
//! per-key ordering, and a tiny-window backpressure run.
use qune::commit::{CommitConfig, DurableVisibility, IngressMessage};
use qune::consumer::VisibilityBoundary;
use qune::consumer_coordinator::{ConsumerConfig, ConsumerCoordinator, SystemClock};
use qune::dispatcher::{lane_for_key, spawn_dispatcher_v2, DispatcherConfig};
use qune::frame::RawMessage;
use qune::netproto::{
    encode_commit_offset, encode_delivery_ack, encode_delivery_nack, encode_fetch,
    encode_join_group, encode_produce, encode_reliable_fetch, read_v2_frame, ACK_COMMITTED,
    ACK_DUPLICATE, ACK_ERROR, ACK_OUT_OF_ORDER, DELIVERY_INVALID, DELIVERY_OK,
    DELIVERY_STALE_SESSION, OP_COMMIT_ACK, OP_DELIVERY_ACK_RESPONSE, OP_DELIVERY_NACK_RESPONSE,
    OP_FETCH_RESPONSE, OP_JOIN_ACK, OP_PRODUCE_ACK, OP_RELIABLE_FETCH, OP_RELIABLE_FETCH_RESPONSE,
};
use qune::server::{run_server_with_config, ServerConfig, V2Broker};
use qune::storage::{LogOffset, PartitionId, SegmentConfig};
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
    let root = std::env::temp_dir().join(format!("qune-e2e-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

const SEG: SegmentConfig = SegmentConfig {
    max_segment_size: 4096,
    max_segment_age: None,
    max_record_size: 8192,
};

fn be_u16(b: &[u8]) -> u16 {
    u16::from_be_bytes(b[..2].try_into().unwrap())
}
fn be_u32(b: &[u8]) -> u32 {
    u32::from_be_bytes(b[..4].try_into().unwrap())
}
fn be_u64(b: &[u8]) -> u64 {
    u64::from_be_bytes(b[..8].try_into().unwrap())
}

struct Broker {
    addr: std::net::SocketAddr,
    #[allow(dead_code)]
    root: PathBuf,
    shutdown: watch::Sender<bool>,
    server_handle: tokio::task::JoinHandle<std::io::Result<()>>,
    dispatcher_handle: tokio::task::JoinHandle<
        Result<Vec<qune::dispatcher::LaneOutcome>, qune::dispatcher::DispatchError>,
    >,
    visibility: Arc<DurableVisibility>,
}

impl Broker {
    async fn start(root: PathBuf, config: DispatcherConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let visibility = Arc::new(DurableVisibility::new());
        let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(64);
        // Legacy v1 channel with a forwarder into the v2 ingress.
        let (legacy_tx, mut legacy_rx) = mpsc::channel::<RawMessage>(64);
        let forwarder_tx = ingress_tx.clone();
        tokio::spawn(async move {
            while let Some(message) = legacy_rx.recv().await {
                let converted = IngressMessage {
                    key: message.key,
                    value: message.value,
                    producer: None,
                    resp: None,
                };
                if forwarder_tx.send(converted).await.is_err() {
                    break;
                }
            }
        });
        let lane_count = config.lane_count;
        let segment_config = config.segment_config;
        let dispatcher_handle =
            spawn_dispatcher_v2(ingress_rx, config, visibility.clone()).unwrap();
        let coordinator_visibility: Arc<dyn VisibilityBoundary> = visibility.clone();
        let coordinator = Arc::new(
            ConsumerCoordinator::open(
                &root,
                segment_config,
                coordinator_visibility,
                ConsumerConfig {
                    ack_timeout_ms: 60_000,
                    ..ConsumerConfig::default()
                },
                Arc::new(SystemClock),
                None,
            )
            .await
            .unwrap(),
        );
        let server_config = ServerConfig {
            v2: Some(V2Broker {
                cluster: None,
                ingress_tx,
                storage_root: root.clone(),
                segment_config,
                visibility: visibility.clone(),
                lane_count,
                health: None,
                coordinator: Some(coordinator),
            }),
            ..ServerConfig::default()
        };
        let (shutdown, shutdown_rx) = watch::channel(false);
        let server_handle = tokio::spawn(run_server_with_config(
            listener,
            legacy_tx,
            server_config,
            shutdown_rx,
        ));
        Self {
            addr,
            root,
            shutdown,
            server_handle,
            dispatcher_handle,
            visibility,
        }
    }

    async fn stop(self) {
        let _ = self.shutdown.send(true);
        // Allow in-flight connection handlers to finish quickly.
        let _ = tokio::time::timeout(Duration::from_secs(5), self.server_handle).await;
        let outcomes = tokio::time::timeout(Duration::from_secs(10), self.dispatcher_handle)
            .await
            .expect("dispatcher did not finish")
            .unwrap()
            .unwrap();
        let _ = outcomes;
    }
}

struct Client {
    stream: BufReader<tokio::net::tcp::OwnedReadHalf>,
    write_half: tokio::net::tcp::OwnedWriteHalf,
}

impl Client {
    async fn connect(addr: std::net::SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (read_half, write_half) = stream.into_split();
        Self {
            stream: BufReader::new(read_half),
            write_half,
        }
    }

    async fn write(&mut self, bytes: &[u8]) {
        self.write_half.write_all(bytes).await.unwrap();
    }

    async fn produce(
        &mut self,
        producer_id: u16,
        producer_seq: u64,
        key: &[u8],
        value: &[u8],
    ) -> (u64, u8) {
        self.write(&encode_produce(producer_id, producer_seq, key, value))
            .await;
        let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut self.stream))
            .await
            .expect("produce ack timed out")
            .unwrap()
            .expect("connection closed before produce ack");
        assert_eq!(frame.opcode, OP_PRODUCE_ACK, "expected ProduceAck");
        assert_eq!(be_u16(&frame.body[0..2]), producer_id);
        assert_eq!(be_u64(&frame.body[2..10]), producer_seq);
        (be_u64(&frame.body[10..18]), frame.body[18])
    }

    async fn fetch(
        &mut self,
        partition: u32,
        from: u64,
        group: Option<&str>,
        max_records: u32,
    ) -> (u64, Vec<(u64, u64, Vec<u8>, Vec<u8>)>) {
        self.write(&encode_fetch(partition, from, group, max_records))
            .await;
        let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut self.stream))
            .await
            .expect("fetch response timed out")
            .unwrap()
            .expect("connection closed before fetch response");
        assert_eq!(frame.opcode, OP_FETCH_RESPONSE, "expected FetchResponse");
        assert_eq!(be_u32(&frame.body[0..4]), partition);
        let next_offset = be_u64(&frame.body[4..12]);
        let count = be_u32(&frame.body[12..16]) as usize;
        let mut pos = 16;
        let mut records = Vec::new();
        for _ in 0..count {
            let sequence = be_u64(&frame.body[pos..pos + 8]);
            pos += 8;
            let offset = be_u64(&frame.body[pos..pos + 8]);
            pos += 8;
            let key_len = be_u16(&frame.body[pos..pos + 2]) as usize;
            pos += 2;
            let value_len = be_u32(&frame.body[pos..pos + 4]) as usize;
            pos += 4;
            let key = frame.body[pos..pos + key_len].to_vec();
            pos += key_len;
            let value = frame.body[pos..pos + value_len].to_vec();
            pos += value_len;
            records.push((sequence, offset, key, value));
        }
        (next_offset, records)
    }

    async fn join(&mut self, partition: u32, group: &str) -> (u64, u64, u8) {
        self.write(&encode_join_group(partition, group)).await;
        let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut self.stream))
            .await
            .expect("join ack timed out")
            .unwrap()
            .expect("connection closed before join ack");
        assert_eq!(frame.opcode, OP_JOIN_ACK, "expected JoinAck");
        (
            be_u64(&frame.body[4..12]),
            be_u64(&frame.body[12..20]),
            frame.body[20],
        )
    }

    async fn reliable_fetch(
        &mut self,
        partition: u32,
        generation: u64,
        max_records: u32,
        group: &str,
    ) -> (u8, Vec<(u64, u64, u64, u32, Vec<u8>, Vec<u8>)>) {
        self.write(&encode_reliable_fetch(
            partition,
            generation,
            max_records,
            group,
        ))
        .await;
        let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut self.stream))
            .await
            .expect("reliable fetch timed out")
            .unwrap()
            .expect("connection closed before reliable fetch");
        assert_eq!(
            frame.opcode, OP_RELIABLE_FETCH_RESPONSE,
            "expected ReliableFetchResponse"
        );
        let status = frame.body[12];
        let count = be_u32(&frame.body[13..17]) as usize;
        let mut pos = 17;
        let mut records = Vec::new();
        for _ in 0..count {
            let delivery_id = be_u64(&frame.body[pos..pos + 8]);
            pos += 8;
            let offset = be_u64(&frame.body[pos..pos + 8]);
            pos += 8;
            let sequence = be_u64(&frame.body[pos..pos + 8]);
            pos += 8;
            let attempt = be_u32(&frame.body[pos..pos + 4]);
            pos += 4;
            let key_len = be_u16(&frame.body[pos..pos + 2]) as usize;
            pos += 2;
            let value_len = be_u32(&frame.body[pos..pos + 4]) as usize;
            pos += 4;
            let key = frame.body[pos..pos + key_len].to_vec();
            pos += key_len;
            let value = frame.body[pos..pos + value_len].to_vec();
            pos += value_len;
            records.push((delivery_id, offset, sequence, attempt, key, value));
        }
        (status, records)
    }

    async fn delivery_ack(
        &mut self,
        nack: bool,
        partition: u32,
        generation: u64,
        delivery_id: u64,
        offset: u64,
        group: &str,
    ) -> (u64, u8) {
        if nack {
            self.write(&encode_delivery_nack(
                partition,
                generation,
                delivery_id,
                offset,
                group,
                "processing failed",
            ))
            .await;
        } else {
            self.write(&encode_delivery_ack(
                partition,
                generation,
                delivery_id,
                offset,
                group,
            ))
            .await;
        }
        let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut self.stream))
            .await
            .expect("delivery response timed out")
            .unwrap()
            .expect("connection closed before delivery response");
        assert_eq!(
            frame.opcode,
            if nack {
                OP_DELIVERY_NACK_RESPONSE
            } else {
                OP_DELIVERY_ACK_RESPONSE
            }
        );
        (be_u64(&frame.body[4..12]), frame.body[12])
    }

    async fn commit(&mut self, partition: u32, offset: u64, group: &str) -> (u64, u8) {
        self.write(&encode_commit_offset(partition, offset, group))
            .await;
        let frame = tokio::time::timeout(Duration::from_secs(10), read_v2_frame(&mut self.stream))
            .await
            .expect("commit ack timed out")
            .unwrap()
            .expect("connection closed before commit ack");
        assert_eq!(frame.opcode, OP_COMMIT_ACK, "expected CommitAck");
        (be_u64(&frame.body[4..12]), frame.body[12])
    }
}

#[tokio::test]
async fn e2e_produce_fetch_commit_and_restart() {
    let root = temp_root("basic");
    let config = DispatcherConfig {
        replication: None,
        storage_root: root.clone(),
        lane_count: 2,
        lane_capacity: 8,
        segment_config: SEG,
        reorder_capacity: 8,
        completion_capacity: 4,
        commit: CommitConfig {
            max_batch: 4,
            max_wait: Duration::from_millis(1),
            adaptive: false,
        },
        ..DispatcherConfig::default()
    };
    let broker = Broker::start(root.clone(), config).await;
    let mut client = Client::connect(broker.addr).await;

    // Produce with durable acks; sequences are contiguous from 0.
    let mut seqs = Vec::new();
    for i in 0..6u64 {
        let key = format!("key-{}", i % 2);
        let value = format!("value-{i}");
        let (global, status) = client.produce(7, i, key.as_bytes(), value.as_bytes()).await;
        assert_eq!(status, ACK_COMMITTED, "seq {i} not committed");
        seqs.push(global);
    }
    seqs.sort_unstable();
    assert_eq!(seqs, (0..6).collect::<Vec<u64>>());

    // Duplicate retry returns the original global sequence, stores nothing.
    let (dup_global, dup_status) = client.produce(7, 2, b"key-0", b"value-2").await;
    assert_eq!(dup_status, ACK_DUPLICATE);
    // key-0 is at even i: producer_seq 2 -> global sequence of that record.
    // It must be one of the committed sequences and differ from a fresh one.
    assert!(dup_global < 6);

    // Out-of-order (gap) is rejected and stores nothing.
    let (gap_global, gap_status) = client.produce(7, 99, b"key-1", b"bad").await;
    assert_eq!(gap_status, ACK_OUT_OF_ORDER);
    assert_eq!(gap_global, u64::MAX);

    // Fetch each partition: only committed records, per-key order preserved.
    let mut fetched: Vec<(u64, Vec<u8>, Vec<u8>)> = Vec::new();
    for partition in 0..2u32 {
        let (next, records) = client.fetch(partition, 0, None, 16).await;
        assert_eq!(next, records.len() as u64);
        for (sequence, _offset, key, value) in records {
            fetched.push((sequence, key, value));
        }
    }
    assert_eq!(fetched.len(), 6, "duplicate/gap records must not be stored");
    fetched.sort();
    for (i, (sequence, key, value)) in fetched.iter().enumerate() {
        assert_eq!(
            *sequence, i as u64,
            "global sequences contiguous after dedup"
        );
        assert_eq!(key, format!("key-{}", i % 2).as_bytes());
        assert_eq!(value, format!("value-{i}").as_bytes());
    }

    // Group commit + committed-offset fetch resumes where the group left off.
    let partition0 = lane_for_key(b"key-0", 2) as u32;
    let visible0 = broker.visibility.visible_end(PartitionId(partition0));
    let (committed, status) = client.commit(partition0, visible0.0, "g1").await;
    assert_eq!(status, 0);
    assert_eq!(committed, visible0.0);
    let (_next, records) = client.fetch(partition0, u64::MAX, Some("g1"), 16).await;
    assert!(
        records.is_empty(),
        "committed fetch must start at the group offset"
    );

    // A different group still sees everything from 0.
    let (_next, records) = client.fetch(partition0, u64::MAX, Some("g2"), 16).await;
    assert!(!records.is_empty(), "independent group must replay from 0");

    // Regression commit is rejected with the current committed offset.
    if visible0.0 > 0 {
        let (off, status) = client.commit(partition0, visible0.0 - 1, "g1").await;
        assert_eq!(status, 1);
        assert_eq!(off, visible0.0);
    }

    drop(client);
    broker.stop().await;

    // Restart: acked records survive, sequences continue, dedup persists.
    let config2 = DispatcherConfig {
        replication: None,
        storage_root: root.clone(),
        lane_count: 2,
        lane_capacity: 8,
        segment_config: SEG,
        reorder_capacity: 8,
        completion_capacity: 4,
        commit: CommitConfig {
            max_batch: 4,
            max_wait: Duration::from_millis(1),
            adaptive: false,
        },
        ..DispatcherConfig::default()
    };
    let broker2 = Broker::start(root.clone(), config2).await;
    let mut client2 = Client::connect(broker2.addr).await;

    // Duplicate of a pre-restart record resolves to its original sequence.
    let (again_global, again_status) = client2.produce(7, 2, b"key-0", b"value-2").await;
    assert_eq!(again_status, ACK_DUPLICATE);
    assert!(again_global < 6);

    // The next in-order produce continues the global sequence at 6.
    let (global, status) = client2.produce(7, 6, b"key-0", b"value-6").await;
    assert_eq!(status, ACK_COMMITTED);
    assert_eq!(global, 6);

    // Committed offsets survive the restart too.
    let (_next, records) = client2.fetch(partition0, u64::MAX, Some("g1"), 16).await;
    assert_eq!(
        records.len(),
        1,
        "g1 should see only the post-restart record"
    );
    assert_eq!(records[0].3, b"value-6");

    drop(client2);
    broker2.stop().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn e2e_concurrent_producers_and_tiny_window_backpressure() {
    let root = temp_root("concurrent");
    let config = DispatcherConfig {
        replication: None,
        storage_root: root.clone(),
        lane_count: 2,
        lane_capacity: 2,
        segment_config: SEG,
        reorder_capacity: 4,
        completion_capacity: 2,
        commit: CommitConfig {
            max_batch: 2,
            max_wait: Duration::from_millis(1),
            adaptive: false,
        },
        ..DispatcherConfig::default()
    };
    let broker = Broker::start(root, config).await;

    // Three producers on separate connections, each ack-before-next.
    let mut handles = Vec::new();
    for producer_id in 1..=3u16 {
        let addr = broker.addr;
        handles.push(tokio::spawn(async move {
            let mut client = Client::connect(addr).await;
            let mut globals = Vec::new();
            for seq in 0..10u64 {
                let key = format!("prod-{producer_id}-key-{}", seq % 3);
                let value = format!("p{producer_id}-{seq}");
                let (global, status) = client
                    .produce(producer_id, seq, key.as_bytes(), value.as_bytes())
                    .await;
                assert_eq!(status, ACK_COMMITTED);
                globals.push(global);
            }
            globals
        }));
    }
    let mut all_globals = Vec::new();
    for handle in handles {
        all_globals.extend(handle.await.unwrap());
    }
    all_globals.sort_unstable();
    assert_eq!(all_globals, (0..30).collect::<Vec<u64>>());

    // Every acked record is fetchable in its partition.
    let mut client = Client::connect(broker.addr).await;
    let mut total = 0usize;
    for partition in 0..2u32 {
        let (_next, records) = client.fetch(partition, 0, None, 1024).await;
        total += records.len();
    }
    assert_eq!(total, 30);

    drop(client);
    broker.stop().await;
    let _ = LogOffset::ZERO;
}

#[tokio::test]
async fn e2e_ack_means_recoverable() {
    // The ack-vs-data invariant: once a ProduceAck(status=committed) is
    // received, the record is visible to consumers and survives a restart.
    let root = temp_root("ack-recoverable");
    let config = DispatcherConfig {
        replication: None,
        storage_root: root.clone(),
        lane_count: 1,
        lane_capacity: 4,
        segment_config: SEG,
        reorder_capacity: 4,
        completion_capacity: 4,
        commit: CommitConfig::default(),
        ..DispatcherConfig::default()
    };
    let broker = Broker::start(root.clone(), config.clone()).await;
    let mut client = Client::connect(broker.addr).await;
    let (global, status) = client.produce(42, 0, b"only-key", b"durable-value").await;
    assert_eq!(status, ACK_COMMITTED);
    assert_eq!(global, 0);
    // Visible immediately after the ack...
    let (_next, records) = client.fetch(0, 0, None, 4).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].3, b"durable-value");
    drop(client);
    broker.stop().await;

    // ...and after a full broker restart. A duplicate produce first syncs
    // us past dispatcher startup (journal recovery + visibility seeding)
    // and proves the dedup mapping survived.
    let broker2 = Broker::start(root.clone(), config).await;
    let mut client2 = Client::connect(broker2.addr).await;
    let (dup_global, dup_status) = client2.produce(42, 0, b"only-key", b"durable-value").await;
    assert_eq!(dup_status, ACK_DUPLICATE);
    assert_eq!(dup_global, 0);
    let (_next, records) = client2.fetch(0, 0, None, 4).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].2, b"only-key");
    assert_eq!(records[0].3, b"durable-value");
    // Any error-status ack would break the invariant; check the error path
    // is distinct by sending an out-of-order seq.
    let (_g, status) = client2.produce(42, 55, b"only-key", b"bad").await;
    assert_eq!(status, ACK_OUT_OF_ORDER);
    assert_ne!(status, ACK_ERROR);
    drop(client2);
    broker2.stop().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn e2e_reliable_delivery_fencing_and_malformed_frames() {
    let root = temp_root("reliable-delivery");
    let config = DispatcherConfig {
        replication: None,
        storage_root: root.clone(),
        lane_count: 1,
        lane_capacity: 8,
        segment_config: SEG,
        reorder_capacity: 16,
        completion_capacity: 8,
        commit: CommitConfig {
            max_batch: 4,
            max_wait: Duration::from_millis(1),
            adaptive: false,
        },
        ..DispatcherConfig::default()
    };
    let broker = Broker::start(root.clone(), config).await;
    let mut client = Client::connect(broker.addr).await;
    for i in 0..3u64 {
        let (global, status) = client
            .produce(9, i, b"reliable-key", format!("value-{i}").as_bytes())
            .await;
        assert_eq!(status, ACK_COMMITTED);
        assert_eq!(global, i);
    }

    let (generation, committed, status) = client.join(0, "reliable-group").await;
    assert_eq!(status, DELIVERY_OK);
    assert_eq!(committed, 0);
    assert!(generation >= 1);

    let (status, records) = client
        .reliable_fetch(0, generation, 10, "reliable-group")
        .await;
    assert_eq!(status, DELIVERY_OK);
    assert_eq!(records.len(), 3);
    assert!(records.iter().all(|record| record.3 == 1));

    let mut stale_client = Client::connect(broker.addr).await;
    let (new_generation, _, status) = stale_client.join(0, "reliable-group").await;
    assert_eq!(status, DELIVERY_OK);
    assert!(new_generation > generation);

    let (_committed, status) = client
        .delivery_ack(
            false,
            0,
            generation,
            records[0].0,
            records[0].1,
            "reliable-group",
        )
        .await;
    assert_eq!(status, DELIVERY_STALE_SESSION);

    let (status, redelivered) = stale_client
        .reliable_fetch(0, new_generation, 10, "reliable-group")
        .await;
    assert_eq!(status, DELIVERY_OK);
    assert_eq!(redelivered.len(), 3);
    assert!(redelivered.iter().all(|record| record.3 == 2));

    let (_committed, status) = stale_client
        .delivery_ack(
            false,
            0,
            new_generation,
            redelivered[2].0,
            redelivered[2].1,
            "reliable-group",
        )
        .await;
    assert_eq!(status, DELIVERY_OK);

    let mut malformed = Vec::new();
    malformed.push(OP_RELIABLE_FETCH);
    malformed.extend_from_slice(&3u32.to_be_bytes());
    malformed.extend_from_slice(&[0u8, 0, 0]);
    stale_client.write(&malformed).await;
    let frame = tokio::time::timeout(
        Duration::from_secs(10),
        read_v2_frame(&mut stale_client.stream),
    )
    .await
    .expect("malformed frame response timed out")
    .unwrap()
    .expect("connection closed on malformed frame");
    assert_eq!(frame.opcode, OP_RELIABLE_FETCH_RESPONSE);
    assert_eq!(frame.body[12], 1);

    let (_committed, status) = stale_client
        .delivery_ack(
            false,
            0,
            new_generation,
            redelivered[0].0,
            redelivered[0].1,
            "reliable-group",
        )
        .await;
    assert_eq!(status, DELIVERY_OK);
    let (committed, status) = stale_client
        .delivery_ack(
            false,
            0,
            new_generation,
            redelivered[1].0,
            redelivered[1].1,
            "reliable-group",
        )
        .await;
    assert_eq!(status, DELIVERY_OK);
    assert_eq!(committed, 3);

    let (_next, legacy_records) = stale_client
        .fetch(0, u64::MAX, Some("reliable-group"), 10)
        .await;
    assert!(legacy_records.is_empty());

    let (_committed, status) = stale_client
        .delivery_ack(true, 0, new_generation, u64::MAX, 99, "reliable-group")
        .await;
    assert_eq!(status, DELIVERY_INVALID);

    drop(client);
    drop(stale_client);
    broker.stop().await;
    let _ = std::fs::remove_dir_all(&root);
}
