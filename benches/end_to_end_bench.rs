//! **LEGACY v1 benchmark — NOT the production v2 path.** This bench drives
//! the v1 `spawn_dispatcher_with_acks` helper (fire-and-forget framing with
//! channel acks; no producer identity, no dedup persistence). It is kept
//! only as a clearly-labelled comparison baseline. The production
//! protocol-v2 benchmark is `benches/v2_production_bench.rs`.
//!
//! Reports throughput plus p50/p95/p99 latency of the v1 ack path.
//! Uses a temp dir; durable syncs included.
//!
//! Run: cargo bench --bench end_to_end_bench
use chronos_mq::commit::{Ack, CommitConfig, DurableVisibility};
use chronos_mq::dispatcher::{spawn_dispatcher_with_acks, DispatcherConfig};
use chronos_mq::frame::encode_frame;
use criterion::{black_box, Criterion};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::mpsc;

const RECORDS: u64 = 2000;

fn percentile(sorted: &mut [Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    sorted.sort();
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

async fn run_once() -> (Duration, Vec<Duration>) {
    let root = std::env::temp_dir().join(format!("chronos-bench-e2e-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (ingress_tx, ingress_rx) = mpsc::channel(4096);
    let (ack_tx, mut ack_rx) = mpsc::channel::<Ack>(4096);
    let config = DispatcherConfig {
        storage_root: root.clone(),
        lane_count: 4,
        lane_capacity: 256,
        reorder_capacity: 1024,
        completion_capacity: 256,
        commit: CommitConfig {
            max_batch: 64,
            max_wait: Duration::from_millis(1),
            adaptive: false,
        },
        ..DispatcherConfig::default()
    };
    let visibility = std::sync::Arc::new(DurableVisibility::new());
    let dispatcher = spawn_dispatcher_with_acks(ingress_rx, config, visibility, ack_tx).unwrap();
    let server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let tx = ingress_tx.clone();
            tokio::spawn(async move {
                let _ = chronos_mq::server::handle_connection(
                    stream,
                    tx,
                    chronos_mq::frame::FrameLimits::default(),
                    tokio::sync::watch::channel(false).1,
                )
                .await;
            });
        }
    });
    let mut client = TcpStream::connect(addr).await.unwrap();
    let started_all = Instant::now();
    let mut latencies = Vec::with_capacity(RECORDS as usize);
    // Send in small waves so ack latency approximates produce->durable-ack.
    let wave = 100u64;
    let mut sent_at: Vec<Instant> = Vec::new();
    for seq in 0..RECORDS {
        let frame = encode_frame(format!("key-{}", seq % 64).as_bytes(), &vec![0u8; 256]).unwrap();
        client.write_all(&frame).await.unwrap();
        sent_at.push(Instant::now());
        if sent_at.len() as u64 >= wave || seq + 1 == RECORDS {
            for t0 in sent_at.drain(..) {
                let ack = ack_rx.recv().await.unwrap();
                black_box(ack.sequence);
                latencies.push(Instant::now().duration_since(t0));
            }
        }
    }
    let total = started_all.elapsed();
    drop(client);
    server.abort();
    dispatcher.await.unwrap().unwrap();
    let _: PathBuf = root;
    (total, latencies)
}

fn main() {
    let mut criterion = Criterion::default()
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));
    criterion.bench_function("end_to_end_durable_produce", |b| {
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let (elapsed, lat) = futures_block_on();
                total += elapsed;
                println!(
                    "records={RECORDS} throughput={:.0} rec/s p50={:?} p95={:?} p99={:?} max={:?}",
                    RECORDS as f64 / elapsed.as_secs_f64(),
                    percentile(&mut lat.clone(), 0.50),
                    percentile(&mut lat.clone(), 0.95),
                    percentile(&mut lat.clone(), 0.99),
                    lat.iter().max().copied().unwrap_or_default(),
                );
            }
            total
        })
    });
}

fn futures_block_on() -> (Duration, Vec<Duration>) {
    // Criterion's iter_custom runs outside a runtime; build a tiny one.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(run_once())
}
