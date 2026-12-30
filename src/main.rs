use chronos_mq::consumer::InMemoryVisibility;
use chronos_mq::dispatcher::{spawn_dispatcher, DispatcherConfig, DEFAULT_INGRESS_CAPACITY};
use chronos_mq::frame::FrameLimits;
use chronos_mq::server::run_server;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

#[tokio::main]
async fn main() -> io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7878".to_string());
    let storage_root = PathBuf::from(
        std::env::args()
            .nth(2)
            .unwrap_or_else(|| "data".to_string()),
    );
    let listener = TcpListener::bind(&addr).await?;
    println!(
        "chronos-mq listening on {}, storage in {}",
        listener.local_addr()?,
        storage_root.display()
    );
    let (ingress_tx, ingress_rx) = mpsc::channel(DEFAULT_INGRESS_CAPACITY);
    let config = DispatcherConfig {
        storage_root,
        ..DispatcherConfig::default()
    };
    let dispatcher = spawn_dispatcher(ingress_rx, config, Arc::new(InMemoryVisibility::new()))?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::select! {
        result = run_server(listener, ingress_tx, FrameLimits::default(), shutdown_rx) => result?,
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
    Ok(())
}
