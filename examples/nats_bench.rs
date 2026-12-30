//! Benchmark client for NATS JetStream with publish-ack-after-fsync,
//! shaped to match benches/end_to_end_bench.rs: 256-byte values, 64 keys,
//! waves of 100, ack latency measured per record via PubAck.
//!
//! Requires a running nats-server with JetStream enabled:
//!   nats-server -js -sd ./jsdata -p 4222
//! The stream is created (fresh) by this client when --create-stream is
//! passed; file storage with fsync before the publish ack.
//!
//! Usage: cargo run --release --example nats_bench -- [--create-stream]
//! Env: NATS_URL (default nats://127.0.0.1:4222), BENCH_RECORDS (2000)
use async_nats::jetstream;
use async_nats::jetstream::context::PublishAckFuture;
use std::time::{Duration, Instant};

fn percentile(sorted: &mut [Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    sorted.sort();
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let create_stream = std::env::args().any(|a| a == "--create-stream");
    let url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());
    let records: u64 = std::env::var("BENCH_RECORDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2000);

    let client = async_nats::connect(&url).await?;
    let js = jetstream::new(client.clone());

    if create_stream {
        let _ = js.delete_stream("BENCH").await;
        js.create_stream(jetstream::stream::Config {
            name: "BENCH".to_string(),
            subjects: vec!["bench.>".to_string()],
            storage: jetstream::stream::StorageType::File,
            ..Default::default()
        })
        .await?;
        println!("created stream BENCH (file storage, fsync before publish ack)");
    }

    let value = vec![0u8; 256];
    let started_all = Instant::now();
    let mut latencies = Vec::with_capacity(records as usize);
    let wave = 100u64;
    let mut sent_at: Vec<Instant> = Vec::new();
    let mut pending: Vec<PublishAckFuture> = Vec::new();
    for seq in 0..records {
        let subject = format!("bench.key-{}", seq % 64);
        let fut = js.publish(subject, value.clone().into()).await?;
        pending.push(fut);
        sent_at.push(Instant::now());
        if sent_at.len() as u64 >= wave || seq + 1 == records {
            for (t0, fut) in sent_at.drain(..).zip(pending.drain(..)) {
                let ack = fut.await?;
                let _ = ack.sequence;
                latencies.push(Instant::now().duration_since(t0));
            }
        }
    }
    let total = started_all.elapsed();
    println!(
        "records={records} throughput={:.0} rec/s p50={:?} p95={:?} p99={:?} max={:?}",
        records as f64 / total.as_secs_f64(),
        percentile(&mut latencies.clone(), 0.50),
        percentile(&mut latencies.clone(), 0.95),
        percentile(&mut latencies.clone(), 0.99),
        latencies.iter().max().copied().unwrap_or_default(),
    );
    let _ = client.flush().await;
    Ok(())
}
