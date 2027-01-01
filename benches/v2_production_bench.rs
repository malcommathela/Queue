//! Production protocol-v2 benchmark (Issue #13).
//!
//! Drives the REAL production path end-to-end over TCP:
//! TCP ingress â†’ framing â†’ producer identity/seq â†’ dispatcher sequencer â†’
//! lane append+sync â†’ completion â†’ reorder â†’ commit journal sync â†’
//! dedup persistence sync â†’ durable ProduceAck observed by the client.
//!
//! Axises: concurrency 1/4/16/64, payload 256B/1KiB/4KiB, key cardinality
//! 1/64/4096, distributions uniform/hot/skewed, plus a duplicate-retry
//! check (retries must resolve as duplicates and store nothing new).
//!
//! Env knobs: BENCH_RECORDS (default 2000), BENCH_WARMUP (default 200,
//! separate warm-up run per case before the measured run).
//! Run: cargo bench --bench v2_production_bench
use chronos_mq::commit::{CommitConfig, DurableVisibility, IngressMessage};
use chronos_mq::dispatcher::{spawn_dispatcher_v2_supervised, DispatcherConfig, PipelineHealth};
use chronos_mq::frame::RawMessage;
use chronos_mq::metrics::Metrics;
use chronos_mq::netproto::{
    encode_produce, read_v2_frame, ACK_COMMITTED, ACK_DUPLICATE, OP_PRODUCE_ACK,
};
use chronos_mq::server::{run_server_with_config, ServerConfig, V2Broker};
use chronos_mq::storage::SegmentConfig;
use criterion::{black_box, Criterion};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

fn records() -> u64 {
    std::env::var("BENCH_RECORDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2000)
}
fn warmup() -> u64 {
    std::env::var("BENCH_WARMUP")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200)
}
/// Issue #14 sweep knobs. Defaults reproduce the Phase 2 baseline exactly:
/// commit 64/1ms fixed, lane 64/**0ms** (pre-#14 lanes drained via
/// `try_recv` with no collection wait). Adaptive arms set BENCH_ADAPTIVE=1
/// (and may raise BENCH_LANE_WAIT_MS explicitly); see docs/BENCHMARK.md §1a.
fn bench_batch() -> (usize, Duration, bool) {
    let max_batch = std::env::var("BENCH_COMMIT_BATCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64);
    let wait_ms: u64 = std::env::var("BENCH_COMMIT_WAIT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let adaptive = std::env::var("BENCH_ADAPTIVE")
        .map(|v| v == "1")
        .unwrap_or(false);
    (max_batch, Duration::from_millis(wait_ms), adaptive)
}
fn bench_lane() -> chronos_mq::batching::BatchPolicy {
    let max_batch = std::env::var("BENCH_LANE_BATCH")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64);
    let wait_ms: u64 = std::env::var("BENCH_LANE_WAIT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let adaptive = std::env::var("BENCH_ADAPTIVE")
        .map(|v| v == "1")
        .unwrap_or(false);
    chronos_mq::batching::BatchPolicy::new(max_batch, Duration::from_millis(wait_ms), adaptive)
}

fn percentile(sorted: &mut [Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    sorted.sort();
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[derive(Clone, Copy, PartialEq)]
enum Dist {
    Uniform,
    Hot,
    Skewed,
}
impl Dist {
    #[allow(dead_code)]
    fn name(self) -> &'static str {
        match self {
            Dist::Uniform => "uniform",
            Dist::Hot => "hot",
            Dist::Skewed => "skewed",
        }
    }
}

fn key_for(i: u64, cardinality: u64, dist: Dist) -> String {
    match dist {
        Dist::Uniform => format!("key-{}", i % cardinality),
        // 80% of traffic on key-0
        Dist::Hot => {
            if i % 5 < 4 {
                "key-0".to_string()
            } else {
                format!("key-{}", 1 + i % cardinality.saturating_sub(1).max(1))
            }
        }
        // Zipf-ish: index ~ i-th triangular head
        Dist::Skewed => {
            let r = i % 100;
            let idx = if r < 50 {
                0
            } else if r < 75 {
                1
            } else if r < 88 {
                2
            } else {
                i % cardinality
            };
            format!("key-{idx}")
        }
    }
}

struct Case {
    name: &'static str,
    concurrency: usize,
    payload: usize,
    cardinality: u64,
    dist: Dist,
}

async fn start_broker(
    root: &std::path::Path,
    metrics: Arc<Metrics>,
) -> (
    std::net::SocketAddr,
    watch::Sender<bool>,
    tokio::task::JoinHandle<
        Result<Vec<chronos_mq::dispatcher::LaneOutcome>, chronos_mq::dispatcher::DispatchError>,
    >,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let visibility = Arc::new(DurableVisibility::new());
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(4096);
    let (legacy_tx, mut legacy_rx) = mpsc::channel::<RawMessage>(4096);
    let fwd = ingress_tx.clone();
    tokio::spawn(async move {
        while let Some(m) = legacy_rx.recv().await {
            if fwd
                .send(IngressMessage {
                    key: m.key,
                    value: m.value,
                    producer: None,
                    resp: None,
                })
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let config = DispatcherConfig {
        storage_root: root.to_path_buf(),
        lane_count: 4,
        lane_capacity: 256,
        segment_config: SegmentConfig {
            max_segment_size: 1 << 20,
            max_segment_age: None,
            max_record_size: 1 << 20,
        },
        reorder_capacity: 4096,
        completion_capacity: 512,
        commit: {
            let (mb, mw, ad) = bench_batch();
            CommitConfig {
                max_batch: mb,
                max_wait: mw,
                adaptive: ad,
            }
        },
        lane_batch: bench_lane(),
        metrics: Some(metrics),
    };
    let lane_count = config.lane_count;
    let segment_config = config.segment_config;
    // Supervised dispatcher (Phase 1, now on main): health gate shared
    // with the broker so the bench exercises the same admission path as
    // production main.
    let health = Arc::new(PipelineHealth::new());
    let dispatcher =
        spawn_dispatcher_v2_supervised(ingress_rx, config, visibility.clone(), health.clone())
            .unwrap();
    let (shutdown, shutdown_rx) = watch::channel(false);
    let server_config = ServerConfig {
        v2: Some(V2Broker {
            ingress_tx,
            health: Some(health),
            storage_root: root.to_path_buf(),
            segment_config,
            visibility,
            lane_count,
            coordinator: None,
        }),
        ..ServerConfig::default()
    };
    let server = tokio::spawn(run_server_with_config(
        listener,
        legacy_tx,
        server_config,
        shutdown_rx,
    ));
    // The server JoinHandle is returned to run_case, which signals shutdown
    // after the workload and awaits termination (bounded) â€” never discarded.
    (addr, shutdown, dispatcher, server)
}

async fn run_case(
    case: &Case,
    n: u64,
    metrics: &Arc<Metrics>,
    root: PathBuf,
) -> (Duration, Vec<Duration>, Vec<Duration>, u64, u64) {
    let (addr, shutdown, dispatcher, server) = start_broker(&root, metrics.clone()).await;
    let mut handles = Vec::new();
    let value = vec![0xABu8; case.payload];
    for p in 0..case.concurrency {
        // Distribute the remainder so stored == n for every case
        // (e.g. 2000 records over 64 producers = 31 or 32 each).
        let per_producer = n / case.concurrency as u64
            + if (p as u64) < n % case.concurrency as u64 {
                1
            } else {
                0
            };
        let value = value.clone();
        let cardinality = case.cardinality;
        let dist = case.dist;
        handles.push(tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let producer_id = (p + 1) as u16;
            let mut lats = Vec::with_capacity(per_producer as usize);
            let mut dup_lats: Vec<Duration> = Vec::new();
            #[allow(unused_assignments)]
            let mut first_global = u64::MAX;
            let mut first_dup_ok = false;
            for seq in 0..per_producer {
                let key = key_for(seq, cardinality, dist);
                let t0 = Instant::now();
                stream
                    .write_all(&encode_produce(producer_id, seq, key.as_bytes(), &value))
                    .await
                    .unwrap();
                let frame =
                    tokio::time::timeout(Duration::from_secs(60), read_v2_frame(&mut stream))
                        .await
                        .expect("ack timeout")
                        .unwrap()
                        .expect("closed before ack");
                assert_eq!(frame.opcode, OP_PRODUCE_ACK);
                let status = frame.body[18];
                assert_eq!(
                    status, ACK_COMMITTED,
                    "producer {producer_id} seq {seq} status {status}"
                );
                // Record the normal produce-to-ack latency IMMEDIATELY,
                // before issuing the duplicate retry below, so duplicate
                // time can never inflate normal produce percentiles.
                lats.push(t0.elapsed());
                black_box(frame.body.len());
                if seq == 0 {
                    first_global = u64::from_be_bytes(frame.body[10..18].try_into().unwrap());
                    // Duplicate retry of seq 0: must resolve as duplicate with same global seq.
                    // Timed separately and reported only as duplicate-retry latency.
                    let dup_t0 = Instant::now();
                    stream
                        .write_all(&encode_produce(producer_id, 0, key.as_bytes(), &value))
                        .await
                        .unwrap();
                    let dup =
                        tokio::time::timeout(Duration::from_secs(60), read_v2_frame(&mut stream))
                            .await
                            .expect("dup ack timeout")
                            .unwrap()
                            .expect("closed before dup ack");
                    dup_lats.push(dup_t0.elapsed());
                    let dstatus = dup.body[18];
                    let dglobal = u64::from_be_bytes(dup.body[10..18].try_into().unwrap());
                    first_dup_ok = dstatus == ACK_DUPLICATE && dglobal == first_global;
                }
            }
            (lats, dup_lats, first_dup_ok)
        }));
    }
    let started = Instant::now();
    let mut all_lats = Vec::new();
    let mut all_dup_lats = Vec::new();
    let mut dup_ok_all = true;
    for h in handles {
        let (lats, dup_lats, dup_ok) = h.await.unwrap();
        dup_ok_all &= dup_ok;
        all_lats.extend(lats);
        all_dup_lats.extend(dup_lats);
    }
    let elapsed = started.elapsed();
    // Bounded, observed shutdown: signal the server, then await BOTH the
    // server and dispatcher with hard timeouts and surface errors/panics.
    // (elapsed above measures only the workload, not shutdown.)
    shutdown
        .send(true)
        .expect("failed to signal benchmark server shutdown");
    let server_result = tokio::time::timeout(Duration::from_secs(30), server)
        .await
        .expect("benchmark server did not terminate within 30s of shutdown signal")
        .expect("benchmark server task panicked");
    server_result.expect("benchmark server returned an error");
    let outcomes = tokio::time::timeout(Duration::from_secs(30), dispatcher)
        .await
        .expect("dispatcher did not terminate within 30s of shutdown")
        .expect("dispatcher task panicked")
        .expect("dispatcher returned an error");
    let stored: u64 = outcomes.iter().map(|o| o.records_appended).sum();
    (elapsed, all_lats, all_dup_lats, stored, dup_ok_all as u64)
}

fn main() {
    let mut crit = Criterion::default()
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));
    let n = records();
    let w = warmup();
    let cases = [
        Case {
            name: "v2/c1/256B",
            concurrency: 1,
            payload: 256,
            cardinality: 64,
            dist: Dist::Uniform,
        },
        Case {
            name: "v2/c4/256B",
            concurrency: 4,
            payload: 256,
            cardinality: 64,
            dist: Dist::Uniform,
        },
        Case {
            name: "v2/c16/256B",
            concurrency: 16,
            payload: 256,
            cardinality: 64,
            dist: Dist::Uniform,
        },
        Case {
            name: "v2/c64/256B",
            concurrency: 64,
            payload: 256,
            cardinality: 64,
            dist: Dist::Uniform,
        },
        Case {
            name: "v2/c4/1KiB",
            concurrency: 4,
            payload: 1024,
            cardinality: 64,
            dist: Dist::Uniform,
        },
        Case {
            name: "v2/c4/4KiB",
            concurrency: 4,
            payload: 4096,
            cardinality: 64,
            dist: Dist::Uniform,
        },
        Case {
            name: "v2/c4/card1",
            concurrency: 4,
            payload: 256,
            cardinality: 1,
            dist: Dist::Uniform,
        },
        Case {
            name: "v2/c4/card4096",
            concurrency: 4,
            payload: 256,
            cardinality: 4096,
            dist: Dist::Uniform,
        },
        Case {
            name: "v2/c4/hot",
            concurrency: 4,
            payload: 256,
            cardinality: 64,
            dist: Dist::Hot,
        },
        Case {
            name: "v2/c4/skewed",
            concurrency: 4,
            payload: 256,
            cardinality: 64,
            dist: Dist::Skewed,
        },
    ];
    for case in &cases {
        let case_name = case.name;
        crit.bench_function(case_name, |b| {
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let metrics = Arc::new(Metrics::new());
                    let root_w = std::env::temp_dir().join(format!("chronos-v2bench-{}-warm", std::process::id()));
                    let _ = std::fs::remove_dir_all(&root_w);
                    let _ = std::fs::create_dir_all(&root_w);
                    let rt = tokio::runtime::Runtime::new().unwrap();
                    // warm-up (separate broker, unmeasured), then measured run.
                    // Stage metrics from the warm-up run must not pollute the
                    // measured numbers, so use a throwaway Metrics for warm-up.
                    let warm_metrics = Arc::new(Metrics::new());
                    let _ = rt.block_on(run_case(case, w, &warm_metrics, root_w.clone()));
                    let _ = std::fs::remove_dir_all(&root_w);
                    let root = std::env::temp_dir().join(format!("chronos-v2bench-{}", std::process::id()));
                    let _ = std::fs::remove_dir_all(&root);
                    let _ = std::fs::create_dir_all(&root);
                    let (elapsed, mut lats, mut dup_lats, stored, dup_ok) = rt.block_on(run_case(case, n, &metrics, root.clone()));
                    assert_eq!(stored, n, "case {case_name} stored {stored} != records {n}");
                    assert_eq!(dup_ok, 1, "case {case_name} duplicate verification failed");
                    let _ = std::fs::remove_dir_all(&root);
                    let (la, ls, cw, js, dd) = metrics.stage_means_us();
                    let lc = metrics.lane_collect_mean_us();
                    let lh = metrics.lane_batch_hist();
                    let jh = metrics.journal_batch_hist();
                    println!(
                        "case={case_name} records={n} stored={stored} dup_ok={dup_ok} throughput={:.0} rec/s {:.2} MB/s p50={:?} p95={:?} p99={:?} dup_retry_p50={:?} dup_retry_mean={:?} | stage_means_us lane_collect={lc:.0} append={la:.0} lane_sync={ls:.0} completion_wait={cw:.0} journal_sync={js:.0} dedup_sync={dd:.0} | lane_hist={lh:?} journal_hist={jh:?} metrics={:?}",
                        n as f64 / elapsed.as_secs_f64(),
                        n as f64 * case.payload as f64 / elapsed.as_secs_f64() / 1e6,
                        percentile(&mut lats, 0.50),
                        percentile(&mut lats.clone(), 0.95),
                        percentile(&mut lats, 0.99),
                        percentile(&mut dup_lats, 0.50),
                        dup_lats.iter().sum::<Duration>()
                            / dup_lats.len().max(1).try_into().unwrap_or(1),
                        metrics.snapshot(),
                    );
                    total += elapsed;
                    std::mem::drop(rt);
                }
                total
            })
        });
    }
}
