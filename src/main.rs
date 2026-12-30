use chronos_mq::commit::DurableVisibility;
use chronos_mq::dispatcher::{spawn_dispatcher, DispatcherConfig, DEFAULT_INGRESS_CAPACITY};
use chronos_mq::frame::FrameLimits;
use chronos_mq::metrics::Metrics;
use chronos_mq::server::{run_server_with_config, ServerConfig};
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
    let (ingress_tx, ingress_rx) = mpsc::channel(DEFAULT_INGRESS_CAPACITY);
    let config = DispatcherConfig {
        storage_root,
        metrics: Some(metrics.clone()),
        ..DispatcherConfig::default()
    };
    let dispatcher = spawn_dispatcher(ingress_rx, config, Arc::new(DurableVisibility::new()))?;
    let server_config = ServerConfig {
        limits: FrameLimits::default(),
        max_connections: env_usize("CHRONOS_MAX_CONNECTIONS").unwrap_or(128),
        idle_timeout: env_usize("CHRONOS_IDLE_TIMEOUT_SECS").map(|s| Duration::from_secs(s as u64)),
        metrics: Some(metrics.clone()),
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::select! {
        result = run_server_with_config(listener, ingress_tx, server_config, shutdown_rx) => result?,
        _ = tokio::signal::ctrl_c() => {
            let _ = shutdown_tx.send(true);
        }
    }
    let lanes = dispatcher
        .await
        .map_err(io::Error::other)?
        .map_err(io::Error::other)?;
    let total: u64 = lanes.iter().map(|lane| lane.records_appended).sum();
    println!("processed {total} messages across {} lanes", lanes.len());
    println!("metrics: {:?}", metrics.snapshot());
    Ok(())
}
