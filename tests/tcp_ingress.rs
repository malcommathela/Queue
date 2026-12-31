use chronos_mq::commit::{CommitConfig, DurableVisibility};
use chronos_mq::dispatcher::{spawn_dispatcher, DispatchError, DispatcherConfig, LaneOutcome};
use chronos_mq::frame::{encode_frame, encode_frame_with_limits, FrameLimits, RawMessage};
use chronos_mq::server::run_server;
use chronos_mq::storage::{LogOffset, LogReader, SegmentConfig, StoredRecord};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

struct ServerOnly {
    addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    handle: JoinHandle<std::io::Result<()>>,
    rx: Option<mpsc::Receiver<RawMessage>>,
}

impl ServerOnly {
    async fn start(capacity: usize, limits: FrameLimits) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::channel(capacity);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(run_server(listener, tx, limits, shutdown_rx));
        Self {
            addr,
            shutdown_tx,
            handle,
            rx: Some(rx),
        }
    }

    async fn stop(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), self.handle).await;
    }
}

static PIPELINE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn pipeline_temp_root() -> PathBuf {
    let n = PIPELINE_COUNTER.fetch_add(1, Ordering::SeqCst);
    let root =
        std::env::temp_dir().join(format!("chronos-tcp-pipeline-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

struct FullPipeline {
    addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    ingress_tx: Option<mpsc::Sender<RawMessage>>,
    server_handle: JoinHandle<std::io::Result<()>>,
    dispatcher_handle: JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>,
    storage_root: PathBuf,
    segment_config: SegmentConfig,
}

impl FullPipeline {
    async fn start(
        ingress_capacity: usize,
        mut config: DispatcherConfig,
        limits: FrameLimits,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::channel(ingress_capacity);
        config.storage_root = pipeline_temp_root();
        let storage_root = config.storage_root.clone();
        let segment_config = config.segment_config;
        let dispatcher_handle =
            spawn_dispatcher(rx, config, Arc::new(DurableVisibility::new())).unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server_handle = tokio::spawn(run_server(listener, tx.clone(), limits, shutdown_rx));
        Self {
            addr,
            shutdown_tx,
            ingress_tx: Some(tx),
            server_handle,
            dispatcher_handle,
            storage_root,
            segment_config,
        }
    }

    async fn finish(self) -> Vec<Vec<StoredRecord>> {
        let Self {
            ingress_tx,
            shutdown_tx,
            server_handle,
            dispatcher_handle,
            storage_root,
            segment_config,
            ..
        } = self;
        drop(ingress_tx);
        let _ = shutdown_tx.send(true);
        tokio::time::timeout(Duration::from_secs(5), server_handle)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let outcomes = tokio::time::timeout(Duration::from_secs(5), dispatcher_handle)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let mut lanes = Vec::new();
        for outcome in &outcomes {
            let mut reader = LogReader::open(
                &storage_root,
                outcome.partition,
                segment_config,
                LogOffset::ZERO,
            )
            .await
            .unwrap();
            let mut records = Vec::new();
            while let Some(record) = reader.next_record().await.unwrap() {
                records.push(record);
            }
            assert_eq!(records.len() as u64, outcome.records_appended);
            lanes.push(records);
        }
        lanes
    }
}

async fn recv_with_timeout(rx: &mut mpsc::Receiver<RawMessage>) -> RawMessage {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn valid_frame_over_loopback() {
    let mut server = ServerOnly::start(16, FrameLimits::default()).await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    client
        .write_all(&encode_frame(b"orders", b"payload").unwrap())
        .await
        .unwrap();
    let mut rx = server.rx.take().unwrap();
    let message = recv_with_timeout(&mut rx).await;
    assert_eq!(
        message,
        RawMessage {
            key: b"orders".to_vec(),
            value: b"payload".to_vec()
        }
    );
    drop(client);
    server.rx = Some(rx);
    server.stop().await;
}

#[tokio::test]
async fn multiple_frames_in_one_write() {
    let mut server = ServerOnly::start(16, FrameLimits::default()).await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    let mut batch = encode_frame(b"a", b"1").unwrap();
    batch.extend_from_slice(&encode_frame(b"b", b"2").unwrap());
    batch.extend_from_slice(&encode_frame(b"c", b"3").unwrap());
    client.write_all(&batch).await.unwrap();
    let mut rx = server.rx.take().unwrap();
    for expected in [b"a".as_slice(), b"b", b"c"] {
        assert_eq!(recv_with_timeout(&mut rx).await.key, expected);
    }
    drop(client);
    server.rx = Some(rx);
    server.stop().await;
}

#[tokio::test]
async fn fragmented_frame_over_loopback() {
    let mut server = ServerOnly::start(16, FrameLimits::default()).await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    let encoded = encode_frame(b"fragile", b"delivered-in-pieces").unwrap();
    for chunk in encoded.chunks(3) {
        client.write_all(chunk).await.unwrap();
        client.flush().await.unwrap();
        tokio::task::yield_now().await;
    }
    let mut rx = server.rx.take().unwrap();
    let message = recv_with_timeout(&mut rx).await;
    assert_eq!(message.key, b"fragile");
    assert_eq!(message.value, b"delivered-in-pieces");
    drop(client);
    server.rx = Some(rx);
    server.stop().await;
}

#[tokio::test]
async fn byte_by_byte_header_delivery() {
    let mut server = ServerOnly::start(16, FrameLimits::default()).await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    let encoded = encode_frame(b"k", b"v").unwrap();
    for byte in &encoded {
        client.write_all(&[*byte]).await.unwrap();
        client.flush().await.unwrap();
    }
    let mut rx = server.rx.take().unwrap();
    assert_eq!(
        recv_with_timeout(&mut rx).await,
        RawMessage {
            key: b"k".to_vec(),
            value: b"v".to_vec()
        }
    );
    drop(client);
    server.rx = Some(rx);
    server.stop().await;
}

#[tokio::test]
async fn clean_eof_between_frames_keeps_server_up() {
    let mut server = ServerOnly::start(16, FrameLimits::default()).await;
    {
        let mut client = TcpStream::connect(server.addr).await.unwrap();
        client
            .write_all(&encode_frame(b"first", b"done").unwrap())
            .await
            .unwrap();
        client.shutdown().await.unwrap();
    }
    let mut rx = server.rx.take().unwrap();
    assert_eq!(recv_with_timeout(&mut rx).await.key, b"first");
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    client
        .write_all(&encode_frame(b"second", b"still-up").unwrap())
        .await
        .unwrap();
    assert_eq!(recv_with_timeout(&mut rx).await.key, b"second");
    drop(client);
    server.rx = Some(rx);
    server.stop().await;
}

#[tokio::test]
async fn truncated_body_closes_connection_and_forwards_nothing() {
    let mut server = ServerOnly::start(16, FrameLimits::default()).await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    let mut data = Vec::new();
    data.extend_from_slice(&16u32.to_be_bytes());
    data.extend_from_slice(&3u32.to_be_bytes());
    data.extend_from_slice(&5u32.to_be_bytes());
    data.extend_from_slice(b"ke");
    client.write_all(&data).await.unwrap();
    client.shutdown().await.unwrap();
    let mut rx = server.rx.take().unwrap();
    let received = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await;
    assert!(
        matches!(received, Ok(None) | Err(_)),
        "no message should be forwarded, got {received:?}"
    );
    drop(client);
    server.rx = Some(rx);
    server.stop().await;
}

#[tokio::test]
async fn truncated_header_closes_connection() {
    let mut server = ServerOnly::start(16, FrameLimits::default()).await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    client.write_all(&[0, 0]).await.unwrap();
    client.shutdown().await.unwrap();
    let mut rx = server.rx.take().unwrap();
    let received = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await;
    assert!(matches!(received, Ok(None) | Err(_)));
    drop(client);
    server.rx = Some(rx);
    server.stop().await;
}

#[tokio::test]
async fn oversized_frame_rejected_over_loopback() {
    let limits = FrameLimits::new(64, 16).unwrap();
    let mut server = ServerOnly::start(16, limits).await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    let mut data = Vec::new();
    data.extend_from_slice(&65u32.to_be_bytes());
    data.extend_from_slice(&3u32.to_be_bytes());
    data.extend_from_slice(&49u32.to_be_bytes());
    data.extend_from_slice(&[b'x'; 52]);
    client.write_all(&data).await.unwrap();
    let mut buf = [0u8; 16];
    let read = tokio::time::timeout(Duration::from_secs(5), client.read(&mut buf))
        .await
        .unwrap();
    assert!(
        matches!(read, Ok(0) | Err(_)),
        "server should close connection on oversized frame, got {read:?}"
    );
    let mut rx = server.rx.take().unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(500), rx.recv())
        .await
        .is_err());
    drop(client);
    server.rx = Some(rx);
    server.stop().await;
}

#[tokio::test]
async fn empty_key_rejected_over_loopback() {
    let server = ServerOnly::start(16, FrameLimits::default()).await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    let mut data = Vec::new();
    data.extend_from_slice(&9u32.to_be_bytes());
    data.extend_from_slice(&0u32.to_be_bytes());
    data.extend_from_slice(&1u32.to_be_bytes());
    data.push(b'v');
    client.write_all(&data).await.unwrap();
    let mut buf = [0u8; 16];
    let read = tokio::time::timeout(Duration::from_secs(5), client.read(&mut buf))
        .await
        .unwrap();
    assert!(
        matches!(read, Ok(0) | Err(_)),
        "server should close connection on empty key, got {read:?}"
    );
    drop(client);
    server.stop().await;
}

#[tokio::test]
async fn concurrent_clients_preserve_per_key_order_and_contiguous_sequences() {
    let pipeline = FullPipeline::start(
        256,
        DispatcherConfig {
            lane_count: 4,
            lane_capacity: 64,
            storage_root: PathBuf::from("unused-overwritten-by-start"),
            segment_config: SegmentConfig {
                max_segment_size: 4096,
                max_segment_age: None,
                max_record_size: 8192,
            },
            reorder_capacity: 64,
            completion_capacity: 64,
            commit: CommitConfig::default(),
            lane_batch: chronos_mq::batching::BatchPolicy::default(),
            metrics: None,
        },
        FrameLimits::default(),
    )
    .await;
    let addr = pipeline.addr;
    let mut clients = Vec::new();
    for c in 0..8u32 {
        clients.push(tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            for i in 0..20u32 {
                let key = format!("client-{c}");
                let frame = encode_frame(key.as_bytes(), &i.to_be_bytes()).unwrap();
                stream.write_all(&frame).await.unwrap();
            }
            stream.shutdown().await.unwrap();
        }));
    }
    for client in clients {
        client.await.unwrap();
    }
    let lanes = pipeline.finish().await;
    let total: usize = lanes.iter().map(Vec::len).sum();
    assert_eq!(total, 160);
    let mut sequences: Vec<u64> = lanes
        .iter()
        .flat_map(|l| l.iter().map(|r| r.producer_sequence))
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (0..160).collect::<Vec<u64>>());
    for c in 0..8u32 {
        let key = format!("client-{c}");
        let mut records: Vec<&StoredRecord> = lanes
            .iter()
            .flatten()
            .filter(|r| r.key == key.as_bytes())
            .collect();
        records.sort_by_key(|r| r.producer_sequence);
        let values: Vec<u32> = records
            .iter()
            .map(|r| u32::from_be_bytes(r.value.clone().try_into().unwrap()))
            .collect();
        assert_eq!(
            values,
            (0..20).collect::<Vec<u32>>(),
            "per-key order for {key}"
        );
    }
}

#[tokio::test]
async fn backpressure_blocks_client_when_ingress_full() {
    let limits = FrameLimits::new(1 << 20, 1024).unwrap();
    let mut server = ServerOnly::start(1, limits).await;
    let mut rx = server.rx.take().unwrap();
    let addr = server.addr;
    let writer = tokio::spawn(async move {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let value = vec![7u8; 256 * 1024];
        for _ in 0..16 {
            let frame = encode_frame_with_limits(
                b"bulk",
                &value,
                &FrameLimits::new(1 << 20, 1024).unwrap(),
            )
            .unwrap();
            match stream.write_all(&frame).await {
                Ok(()) => {}
                Err(_) => return,
            }
        }
    });
    let mut writer = writer;
    let completed = tokio::time::timeout(Duration::from_secs(3), &mut writer).await;
    assert!(
        completed.is_err(),
        "client writes must block once the bounded ingress channel and socket buffers are full"
    );
    writer.abort();
    let _ = writer.await;
    assert_eq!(rx.try_recv().map(|m| m.key).unwrap_or_default(), b"bulk");
    drop(rx);
    server.stop().await;
}

#[tokio::test]
async fn receiver_shutdown_closes_connection_handlers() {
    let mut server = ServerOnly::start(4, FrameLimits::default()).await;
    let rx = server.rx.take().unwrap();
    drop(rx);
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    let _ = client
        .write_all(&encode_frame(b"key", b"value").unwrap())
        .await;
    let mut buf = [0u8; 16];
    let read = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match client.read(&mut buf).await {
                Ok(0) => return 0,
                Ok(_) => continue,
                Err(_) => return 0,
            }
        }
    })
    .await;
    assert_eq!(
        read.unwrap(),
        0,
        "connection should close after receiver shutdown"
    );
    drop(client);
    server.stop().await;
}

#[tokio::test]
async fn graceful_shutdown_with_idle_client() {
    let server = ServerOnly::start(16, FrameLimits::default()).await;
    let addr = server.addr;
    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(&encode_frame(b"idle", b"before-shutdown").unwrap())
        .await
        .unwrap();
    let shutdown_tx = server.shutdown_tx.clone();
    let _ = shutdown_tx.send(true);
    let result = tokio::time::timeout(Duration::from_secs(5), server.handle).await;
    assert!(
        result.is_ok(),
        "server should shut down gracefully even with an idle client"
    );
    result.unwrap().unwrap().unwrap();
    let mut buf = [0u8; 16];
    let read = tokio::time::timeout(Duration::from_secs(5), client.read(&mut buf)).await;
    assert!(matches!(read, Ok(Ok(0)) | Ok(Err(_))));
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "listener should be closed after shutdown"
    );
}
