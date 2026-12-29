use chronos_mq::dispatcher::{spawn_dispatcher, DispatcherConfig, DEFAULT_INGRESS_CAPACITY};
use chronos_mq::frame::FrameLimits;
use chronos_mq::server::run_server;
use std::io;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

#[tokio::main]
async fn main() -> io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:7878".to_string());
    let listener = TcpListener::bind(&addr).await?;
    println!("chronos-mq listening on {}", listener.local_addr()?);
    let (ingress_tx, ingress_rx) = mpsc::channel(DEFAULT_INGRESS_CAPACITY);
    let dispatcher = spawn_dispatcher(ingress_rx, DispatcherConfig::default())?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::select! {
        result = run_server(listener, ingress_tx, FrameLimits::default(), shutdown_rx) => result?,
        _ = tokio::signal::ctrl_c() => {
            let _ = shutdown_tx.send(true);
        }
    }
    let lanes = dispatcher.await.map_err(io::Error::other)?;
    let total: usize = lanes.iter().map(Vec::len).sum();
    println!("processed {total} messages across {} lanes", lanes.len());
    Ok(())
}
