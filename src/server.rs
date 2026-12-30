use crate::frame::{read_frame, FrameError, FrameLimits, RawMessage};
use crate::metrics::Metrics;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncRead;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::task::JoinHandle;

#[derive(Clone)]
pub struct ServerConfig {
    pub limits: FrameLimits,
    pub max_connections: usize,
    pub idle_timeout: Option<Duration>,
    pub metrics: Option<Arc<Metrics>>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            limits: FrameLimits::default(),
            max_connections: 128,
            idle_timeout: None,
            metrics: None,
        }
    }
}

pub async fn handle_connection<R>(
    reader: R,
    ingress_tx: mpsc::Sender<RawMessage>,
    limits: FrameLimits,
    shutdown: watch::Receiver<bool>,
) -> Result<u64, FrameError>
where
    R: AsyncRead + Unpin,
{
    handle_connection_with_options(reader, ingress_tx, limits, shutdown, None, None).await
}

pub async fn handle_connection_with_options<R>(
    mut reader: R,
    ingress_tx: mpsc::Sender<RawMessage>,
    limits: FrameLimits,
    mut shutdown: watch::Receiver<bool>,
    idle_timeout: Option<Duration>,
    metrics: Option<Arc<Metrics>>,
) -> Result<u64, FrameError>
where
    R: AsyncRead + Unpin,
{
    let mut forwarded: u64 = 0;
    loop {
        if *shutdown.borrow() {
            return Ok(forwarded);
        }
        let read = if let Some(timeout) = idle_timeout {
            tokio::select! {
                _ = shutdown.changed() => return Ok(forwarded),
                _ = tokio::time::sleep(timeout) => {
                    if let Some(metrics) = &metrics {
                        metrics.inc(&metrics.idle_timeouts);
                    }
                    tracing::debug!(forwarded, timeout_secs = timeout.as_secs(), "idle connection closed");
                    return Ok(forwarded);
                }
                result = read_frame(&mut reader, &limits) => result,
            }
        } else {
            tokio::select! {
                _ = shutdown.changed() => return Ok(forwarded),
                result = read_frame(&mut reader, &limits) => result,
            }
        };
        let message = match read {
            Ok(Some(message)) => message,
            Ok(None) => return Ok(forwarded),
            Err(e) => {
                if let Some(metrics) = &metrics {
                    metrics.inc(&metrics.frames_rejected);
                }
                tracing::warn!(error = %e, "frame rejected, closing connection");
                return Err(e);
            }
        };
        if let Some(metrics) = &metrics {
            metrics.inc(&metrics.frames_received);
        }
        tokio::select! {
            _ = shutdown.changed() => return Ok(forwarded),
            result = ingress_tx.send(message) => {
                if result.is_err() {
                    if let Some(metrics) = &metrics {
                        metrics.inc(&metrics.receiver_closed);
                    }
                    return Err(FrameError::ReceiverClosed);
                }
                forwarded += 1;
            }
        }
    }
}

async fn handle_tcp_connection(
    stream: TcpStream,
    ingress_tx: mpsc::Sender<RawMessage>,
    config: ServerConfig,
    shutdown: watch::Receiver<bool>,
    permit: tokio::sync::OwnedSemaphorePermit,
) {
    if let Some(metrics) = &config.metrics {
        metrics.inc(&metrics.active_connections);
    }
    let _permit = permit;
    let metrics = config.metrics.clone();
    let _ = handle_connection_with_options(
        stream,
        ingress_tx,
        config.limits,
        shutdown,
        config.idle_timeout,
        metrics.clone(),
    )
    .await;
    if let Some(metrics) = &metrics {
        metrics.dec(&metrics.active_connections);
    }
}

pub async fn run_server(
    listener: TcpListener,
    ingress_tx: mpsc::Sender<RawMessage>,
    limits: FrameLimits,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    run_server_with_config(
        listener,
        ingress_tx,
        ServerConfig {
            limits,
            ..ServerConfig::default()
        },
        shutdown,
    )
    .await
}

pub async fn run_server_with_config(
    listener: TcpListener,
    ingress_tx: mpsc::Sender<RawMessage>,
    config: ServerConfig,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let semaphore = Arc::new(Semaphore::new(config.max_connections.max(1)));
    let mut handlers: Vec<JoinHandle<()>> = Vec::new();
    loop {
        handlers.retain(|h| !h.is_finished());
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        for handler in handlers {
                            let _ = handler.await;
                        }
                        return Err(e);
                    }
                };
                if let Some(metrics) = &config.metrics {
                    metrics.inc(&metrics.connections_accepted);
                }
                match semaphore.clone().try_acquire_owned() {
                    Ok(permit) => {
                        tracing::debug!(peer = %stream.peer_addr().map(|a| a.to_string()).unwrap_or_else(|_| "?".to_string()), "connection accepted");
                        handlers.push(tokio::spawn(handle_tcp_connection(stream, ingress_tx.clone(), config.clone(), shutdown.clone(), permit)));
                    }
                    Err(_) => {
                        if let Some(metrics) = &config.metrics {
                            metrics.inc(&metrics.connections_rejected);
                        }
                        tracing::warn!(limit = config.max_connections, "connection rejected at limit");
                        drop(stream);
                    }
                }
            }
        }
    }
    for handler in handlers {
        let _ = handler.await;
    }
    Ok(())
}
