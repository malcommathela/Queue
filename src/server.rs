use crate::commit::{DurableVisibility, IngressAck, IngressMessage};
use crate::consumer::{load_committed, persist_committed, GroupId, VisibilityBoundary};
use crate::frame::{read_frame, FrameError, FrameLimits, RawMessage};
use crate::metrics::Metrics;
use crate::netproto::{
    encode_produce_ack, parse_commit, parse_fetch, parse_produce, read_v2_frame, ProduceAck,
    ACK_ERROR, OP_COMMIT_OFFSET, OP_FETCH, OP_PRODUCE,
};
use crate::storage::{LogOffset, LogReader, PartitionId, SegmentConfig};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::task::JoinHandle;

#[derive(Clone)]
pub struct ServerConfig {
    pub limits: FrameLimits,
    pub max_connections: usize,
    pub idle_timeout: Option<Duration>,
    pub metrics: Option<Arc<Metrics>>,
    /// Enables protocol v2 (produce acks / fetch / commit over TCP) when
    /// present. `None` keeps the legacy fire-and-forget v1 behaviour.
    pub v2: Option<V2Broker>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            limits: FrameLimits::default(),
            max_connections: 128,
            idle_timeout: None,
            metrics: None,
            v2: None,
        }
    }
}

/// Shared state for protocol v2 connections.
#[derive(Clone)]
pub struct V2Broker {
    pub ingress_tx: mpsc::Sender<IngressMessage>,
    pub storage_root: PathBuf,
    pub segment_config: SegmentConfig,
    pub visibility: Arc<DurableVisibility>,
    pub lane_count: usize,
    /// Pipeline health: when failed, produce admission is refused
    /// (error ack, never a success ack) instead of queueing work whose
    /// durability is uncertain. `None` = always admit (tests/legacy).
    pub health: Option<Arc<crate::dispatcher::PipelineHealth>>,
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
    if config.v2.is_some() {
        let (read_half, write_half) = stream.into_split();
        let _ = handle_v2_connection(
            BufReader::new(read_half),
            write_half,
            ingress_tx,
            config.clone(),
            shutdown,
        )
        .await;
    } else {
        let _ = handle_connection_with_options(
            stream,
            ingress_tx,
            config.limits,
            shutdown,
            config.idle_timeout,
            metrics.clone(),
        )
        .await;
    }
    if let Some(metrics) = &metrics {
        metrics.dec(&metrics.active_connections);
    }
}

/// Protocol v2 connection: peeks the first byte of each frame to dispatch
/// between v1 bare frames (forwarded fire-and-forget to the legacy ingress)
/// and v2 opcode frames (produce-with-ack, fetch, commit-offset).
async fn handle_v2_connection<R, W>(
    mut reader: BufReader<R>,
    mut writer: W,
    legacy_tx: mpsc::Sender<RawMessage>,
    config: ServerConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<u64, FrameError>
where
    R: AsyncRead + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let broker = config.v2.clone().expect("v2 enabled");
    let metrics = config.metrics.clone();
    let mut handled: u64 = 0;
    loop {
        if *shutdown.borrow() {
            return Ok(handled);
        }
        // Peek the first byte: v2 opcodes are >= 0x10, a v1 frame-length
        // prefix for any frame < 16 MiB starts with 0x00.
        let first = {
            let peek_read = async {
                match reader.fill_buf().await {
                    Ok([]) => PeekResult::Eof,
                    Ok(buf) => PeekResult::Byte(buf[0]),
                    Err(e) => PeekResult::Err(e),
                }
            };
            let peeked = if let Some(timeout) = config.idle_timeout {
                tokio::select! {
                    _ = shutdown.changed() => return Ok(handled),
                    _ = tokio::time::sleep(timeout) => {
                        if let Some(m) = &metrics { m.inc(&m.idle_timeouts); }
                        return Ok(handled);
                    }
                    result = peek_read => result,
                }
            } else {
                tokio::select! {
                    _ = shutdown.changed() => return Ok(handled),
                    result = peek_read => result,
                }
            };
            match peeked {
                PeekResult::Eof => return Ok(handled),
                PeekResult::Err(e) => return Err(FrameError::Io(e)),
                PeekResult::Byte(b) => b,
            }
        };
        if is_v2_opcode(first) {
            let frame = match read_v2_frame(&mut reader).await {
                Ok(Some(frame)) => frame,
                Ok(None) => return Ok(handled),
                Err(e) => {
                    if let Some(m) = &metrics {
                        m.inc(&m.frames_rejected);
                    }
                    return Err(e);
                }
            };
            if let Some(m) = &metrics {
                m.inc(&m.frames_received);
            }
            match frame.opcode {
                OP_PRODUCE => {
                    handled += 1;
                    let ack = handle_v2_produce(&broker, &frame.body, &metrics, &mut shutdown)
                        .await
                        .unwrap_or(ProduceAck {
                            producer_id: 0,
                            producer_seq: 0,
                            global_sequence: u64::MAX,
                            status: ACK_ERROR,
                        });
                    let bytes = encode_produce_ack(&ack);
                    if writer.write_all(&bytes).await.is_err() {
                        return Ok(handled);
                    }
                }
                OP_FETCH => {
                    handled += 1;
                    if let Some(m) = &metrics {
                        m.inc(&m.fetch_requests);
                    }
                    match handle_v2_fetch(&broker, &frame.body).await {
                        Ok(bytes) => {
                            if writer.write_all(&bytes).await.is_err() {
                                return Ok(handled);
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "fetch failed, closing connection");
                            return Err(FrameError::Io(io::Error::other(e.to_string())));
                        }
                    }
                }
                OP_COMMIT_OFFSET => {
                    handled += 1;
                    match handle_v2_commit(&broker, &frame.body).await {
                        Ok(bytes) => {
                            if writer.write_all(&bytes).await.is_err() {
                                return Ok(handled);
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "commit failed, closing connection");
                            return Err(FrameError::Io(io::Error::other(e.to_string())));
                        }
                    }
                }
                _ => {
                    if let Some(m) = &metrics {
                        m.inc(&m.frames_rejected);
                    }
                    return Err(FrameError::Io(io::Error::other("unknown v2 opcode")));
                }
            }
        } else {
            // Legacy v1 frame on a v2 connection: forward fire-and-forget.
            let message = match read_frame(&mut reader, &config.limits).await {
                Ok(Some(message)) => message,
                Ok(None) => return Ok(handled),
                Err(e) => {
                    if let Some(m) = &metrics {
                        m.inc(&m.frames_rejected);
                    }
                    return Err(e);
                }
            };
            if let Some(m) = &metrics {
                m.inc(&m.frames_received);
            }
            let sent = tokio::select! {
                _ = shutdown.changed() => return Ok(handled),
                result = legacy_tx.send(message) => result,
            };
            if sent.is_err() {
                if let Some(m) = &metrics {
                    m.inc(&m.receiver_closed);
                }
                return Err(FrameError::ReceiverClosed);
            }
            handled += 1;
        }
    }
}

enum PeekResult {
    Eof,
    Byte(u8),
    Err(io::Error),
}

fn is_v2_opcode(byte: u8) -> bool {
    matches!(byte, OP_PRODUCE | OP_FETCH | OP_COMMIT_OFFSET)
}

async fn handle_v2_produce(
    broker: &V2Broker,
    body: &[u8],
    metrics: &Option<Arc<Metrics>>,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<ProduceAck> {
    let (producer_id, producer_seq, key, value) = match parse_produce(body) {
        Ok(parsed) => parsed,
        Err(e) => {
            tracing::warn!(error = %e, "invalid v2 produce frame");
            if let Some(m) = metrics {
                m.inc(&m.frames_rejected);
            }
            return Some(ProduceAck {
                producer_id: 0,
                producer_seq: 0,
                global_sequence: u64::MAX,
                status: ACK_ERROR,
            });
        }
    };
    // Admission gate (Issue #12): a failed pipeline must not accept new
    // work — its durability is uncertain. Refuse with an error ack rather
    // than queueing into a dead pipeline or (worse) acking success.
    if let Some(health) = &broker.health {
        if health.is_failed() {
            tracing::warn!("produce refused: pipeline unhealthy");
            return Some(ProduceAck {
                producer_id,
                producer_seq,
                global_sequence: u64::MAX,
                status: ACK_ERROR,
            });
        }
    }
    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel::<IngressAck>();
    let message = IngressMessage {
        key,
        value,
        producer: Some((producer_id, producer_seq)),
        resp: Some(resp_tx),
    };
    let sent = tokio::select! {
        _ = shutdown.changed() => return None,
        result = broker.ingress_tx.send(message) => result,
    };
    if sent.is_err() {
        if let Some(m) = metrics {
            m.inc(&m.receiver_closed);
        }
        return Some(ProduceAck {
            producer_id,
            producer_seq,
            global_sequence: u64::MAX,
            status: ACK_ERROR,
        });
    }
    // Race the reply against pipeline failure: if the pipeline dies while
    // a request is in flight, resolve as an error ack (retryable) unless
    // the durable ack already arrived. A success ack is only ever the
    // coordinator's post-sync reply, so this can never fabricate one.
    let mut resp_rx = resp_rx;
    let ack_result: Option<IngressAck> = match &broker.health {
        Some(health) => {
            tokio::select! {
                biased;
                result = &mut resp_rx => result.ok(),
                _ = health.failed() => {
                    // Give an already-arrived ack priority on this poll.
                    resp_rx.try_recv().ok()
                }
            }
        }
        None => (&mut resp_rx).await.ok(),
    };
    match ack_result {
        Some(ack) => Some(ProduceAck {
            producer_id,
            producer_seq,
            global_sequence: ack.global_sequence,
            status: ack.status,
        }),
        None => Some(ProduceAck {
            producer_id,
            producer_seq,
            global_sequence: u64::MAX,
            status: ACK_ERROR,
        }),
    }
}

async fn handle_v2_fetch(broker: &V2Broker, body: &[u8]) -> Result<Vec<u8>, String> {
    let (partition_id, from, group, max_records) = parse_fetch(body).map_err(|e| e.to_string())?;
    let partition = PartitionId(partition_id);
    let start = match from {
        u64::MAX => {
            let group_name = group
                .as_deref()
                .ok_or("group required for committed fetch")?;
            let group_id = GroupId::new(group_name).map_err(|e| e.to_string())?;
            load_committed(&broker.storage_root, &group_id, partition)
                .await
                .map_err(|e| e.to_string())?
        }
        offset => LogOffset(offset),
    };
    let visible_end = broker.visibility.visible_end(partition);
    let mut out = Vec::with_capacity(5 + 4 + 8 + 4);
    out.push(crate::netproto::OP_FETCH_RESPONSE);
    // Placeholder for length; patched after records are encoded.
    out.extend_from_slice(&[0u8; 4]);
    out.extend_from_slice(&partition_id.to_be_bytes());
    let header_end = out.len() + 8 + 4;
    out.extend_from_slice(&[0u8; 8]); // next_offset placeholder
    out.extend_from_slice(&[0u8; 4]); // record_count placeholder
    let mut next_offset = start;
    let mut count: u32 = 0;
    if start < visible_end {
        let mut reader = LogReader::open(
            &broker.storage_root,
            partition,
            broker.segment_config,
            start,
        )
        .await
        .map_err(|e| e.to_string())?;
        while count < max_records {
            if reader.next_offset() >= visible_end {
                break;
            }
            match reader.next_record().await {
                Ok(Some(record)) => {
                    out.extend_from_slice(&record.producer_sequence.to_be_bytes());
                    out.extend_from_slice(&record.offset.0.to_be_bytes());
                    out.extend_from_slice(&(record.key.len() as u16).to_be_bytes());
                    out.extend_from_slice(&(record.value.len() as u32).to_be_bytes());
                    out.extend_from_slice(&record.key);
                    out.extend_from_slice(&record.value);
                    next_offset = record.offset.inc();
                    count += 1;
                }
                Ok(None) => break,
                Err(e) => return Err(e.to_string()),
            }
        }
    }
    let body_len = (out.len() - 5) as u32;
    out[1..5].copy_from_slice(&body_len.to_be_bytes());
    out[9..17].copy_from_slice(&next_offset.0.to_be_bytes());
    out[17..21].copy_from_slice(&count.to_be_bytes());
    let _ = header_end;
    Ok(out)
}

async fn handle_v2_commit(broker: &V2Broker, body: &[u8]) -> Result<Vec<u8>, String> {
    let (partition_id, offset, group_name) = parse_commit(body).map_err(|e| e.to_string())?;
    let partition = PartitionId(partition_id);
    let group_id = GroupId::new(&group_name).map_err(|e| e.to_string())?;
    let committed = LogOffset(offset);
    let visible_end = broker.visibility.visible_end(partition);
    let current = load_committed(&broker.storage_root, &group_id, partition)
        .await
        .map_err(|e| e.to_string())?;
    let encode_ack = |status: u8, off: LogOffset| -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + 4 + 8 + 1);
        out.push(crate::netproto::OP_COMMIT_ACK);
        out.extend_from_slice(&((4 + 8 + 1) as u32).to_be_bytes());
        out.extend_from_slice(&partition_id.to_be_bytes());
        out.extend_from_slice(&off.0.to_be_bytes());
        out.push(status);
        out
    };
    if committed < current || committed > visible_end {
        return Ok(encode_ack(1, current));
    }
    persist_committed(&broker.storage_root, &group_id, partition, committed)
        .await
        .map_err(|e| e.to_string())?;
    Ok(encode_ack(0, committed))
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
