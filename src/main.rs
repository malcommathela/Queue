use chronos_mq::commit::{DurableVisibility, IngressMessage};
use chronos_mq::dispatcher::{
    spawn_dispatcher_v2_supervised, DispatcherConfig, PipelineHealth, DEFAULT_INGRESS_CAPACITY,
};
use chronos_mq::frame::{FrameLimits, RawMessage};
use chronos_mq::metrics::Metrics;
use chronos_mq::server::{run_server_with_config, ServerConfig, V2Broker};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

fn env_usize(name: &str) -> Option<usize> {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
}

#[tokio::main]
async fn main() -> io::Result<()> {
    tracing_subscriber::fmt::init();
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7878".to_string());
    let storage_root = PathBuf::from(
        std::env::args()
            .nth(2)
            .unwrap_or_else(|| "data".to_string()),
    );
    let listener = TcpListener::bind(&addr).await?;
    let metrics = Arc::new(Metrics::new());
    println!(
        "chronos-mq listening on {}, storage in {}",
        listener.local_addr()?,
        storage_root.display()
    );
    let (ingress_tx, ingress_rx) = mpsc::channel::<IngressMessage>(DEFAULT_INGRESS_CAPACITY);
    // Legacy v1 channel: a forwarder converts bare frames into the v2
    // ingress pipeline (no producer identity, no reply channel).
    let (legacy_tx, mut legacy_rx) = mpsc::channel::<RawMessage>(DEFAULT_INGRESS_CAPACITY);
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
    let visibility = Arc::new(DurableVisibility::new());
    let config = DispatcherConfig {
        storage_root: storage_root.clone(),
        metrics: Some(metrics.clone()),
        ..DispatcherConfig::default()
    };
    let lane_count = config.lane_count;
    let segment_config = config.segment_config;
    // Supervision (Issue #12): one health flag for the whole pipeline.
    // Any fatal lane/coordinator/dispatcher failure marks it failed; the
    // supervisor below stops admission (server shutdown) immediately, so
    // no new producer can be acked after durability became uncertain.
    let health = Arc::new(PipelineHealth::new());
    let dispatcher =
        spawn_dispatcher_v2_supervised(ingress_rx, config, visibility.clone(), health.clone())?;
    let server_config = ServerConfig {
        limits: FrameLimits::default(),
        max_connections: env_usize("CHRONOS_MAX_CONNECTIONS").unwrap_or(128),
        idle_timeout: env_usize("CHRONOS_IDLE_TIMEOUT_SECS").map(|s| Duration::from_secs(s as u64)),
        metrics: Some(metrics.clone()),
        v2: Some(V2Broker {
            ingress_tx,
            storage_root,
            segment_config,
            visibility,
            lane_count,
        }),
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let supervisor_health = health.clone();
    let supervisor_shutdown = shutdown_tx.clone();
    let supervisor = tokio::spawn(async move {
        supervisor_health.failed().await;
        tracing::error!("pipeline failure: stopping admission");
        let _ = supervisor_shutdown.send(true);
    });
    tokio::select! {
        result = run_server_with_config(listener, legacy_tx, server_config, shutdown_rx) => result?,
        _ = tokio::signal::ctrl_c() => {
            let _ = shutdown_tx.send(true);
        }
    }
    supervisor.abort();
    let lanes = dispatcher
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)?;
    let total: u64 = lanes.iter().map(|lane| lane.records_appended).sum();
    println!("processed {total} messages across {} lanes", lanes.len());
    println!("metrics: {:?}", metrics.snapshot());
    Ok(())
}
