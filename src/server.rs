use crate::frame::{read_frame, FrameError, FrameLimits, RawMessage};
use std::io;
use tokio::io::AsyncRead;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

pub async fn handle_connection<R>(
    mut reader: R,
    ingress_tx: mpsc::Sender<RawMessage>,
    limits: FrameLimits,
    mut shutdown: watch::Receiver<bool>,
) -> Result<u64, FrameError>
where
    R: AsyncRead + Unpin,
{
    let mut forwarded: u64 = 0;
    loop {
        if *shutdown.borrow() {
            return Ok(forwarded);
        }
        let read = tokio::select! {
            _ = shutdown.changed() => return Ok(forwarded),
            result = read_frame(&mut reader, &limits) => result,
        };
        let Some(message) = read? else {
            return Ok(forwarded);
        };
        tokio::select! {
            _ = shutdown.changed() => return Ok(forwarded),
            result = ingress_tx.send(message) => {
                if result.is_err() {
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
    limits: FrameLimits,
    shutdown: watch::Receiver<bool>,
) {
    let _ = handle_connection(stream, ingress_tx, limits, shutdown).await;
}

pub async fn run_server(
    listener: TcpListener,
    ingress_tx: mpsc::Sender<RawMessage>,
    limits: FrameLimits,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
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
                handlers.push(tokio::spawn(handle_tcp_connection(stream, ingress_tx.clone(), limits, shutdown.clone())));
            }
        }
    }
    for handler in handlers {
        let _ = handler.await;
    }
    Ok(())
}
