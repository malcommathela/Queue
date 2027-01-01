use crate::cluster::{QuneRaft, QuneTypeConfig};
use openraft::errors::{RPCError, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendError, SnapshotResponse, StreamAppendError, VoteRequest,
    VoteResponse,
};
use openraft::storage::Snapshot;
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, VoteOf};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const MAX_RPC_FRAME: usize = 64 << 20;

#[derive(Serialize, Deserialize)]
enum RpcRequest {
    Append(AppendEntriesRequest<QuneTypeConfig>),
    Vote(VoteRequest<QuneTypeConfig>),
    Snapshot(InstallSnapshotWire),
}

#[derive(Serialize, Deserialize)]
struct InstallSnapshotWire {
    vote: VoteOf<QuneTypeConfig>,
    meta: SnapshotMetaOf<QuneTypeConfig>,
    data: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
enum RpcResponse {
    Append(Result<Option<LogIdOf<QuneTypeConfig>>, StreamAppendError<QuneTypeConfig>>),
    Vote(Result<VoteResponse<QuneTypeConfig>, String>),
    Snapshot(Result<SnapshotResponse<QuneTypeConfig>, String>),
}

fn unreachable<E: std::error::Error + 'static>(e: &E) -> RPCError<QuneTypeConfig> {
    RPCError::Unreachable(Unreachable::new(e))
}

fn streaming_unreachable<E: std::error::Error + 'static>(e: &E) -> StreamingError<QuneTypeConfig> {
    StreamingError::Unreachable(Unreachable::new(e))
}

async fn read_frame<S>(stream: &mut S) -> Result<Option<Vec<u8>>, io::Error>
where
    S: tokio::io::AsyncRead + Unpin,
{
    let mut len_buf = [0u8; 4];
    let mut filled = 0usize;
    while filled < 4 {
        match stream.read(&mut len_buf[filled..4]).await {
            Ok(0) => {
                if filled == 0 {
                    return Ok(None);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated rpc frame header",
                ));
            }
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_RPC_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "rpc frame too large",
        ));
    }
    let mut buf = vec![0u8; len];
    let mut filled = 0usize;
    while filled < len {
        match stream.read(&mut buf[filled..]).await {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated rpc frame body",
                ))
            }
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(Some(buf))
}

async fn write_frame<S>(stream: &mut S, bytes: &[u8]) -> Result<(), io::Error>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    stream
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .await?;
    stream.write_all(bytes).await?;
    stream.flush().await
}

pub struct TcpNetworkFactory {
    peers: Arc<BTreeMap<u64, String>>,
}

impl TcpNetworkFactory {
    pub fn new(peers: BTreeMap<u64, String>) -> Self {
        Self {
            peers: Arc::new(peers),
        }
    }
}

pub struct TcpPeer {
    addr: String,
}

impl TcpPeer {
    async fn call(
        &mut self,
        request: &RpcRequest,
    ) -> Result<RpcResponse, RPCError<QuneTypeConfig>> {
        let bytes = serde_json::to_vec(request).map_err(|e| unreachable(&e))?;
        let mut stream = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::net::TcpStream::connect(&self.addr),
        )
        .await
        .map_err(|_| unreachable(&io::Error::new(io::ErrorKind::TimedOut, "connect timeout")))?
        .map_err(|e| unreachable(&e))?;
        write_frame(&mut stream, &bytes)
            .await
            .map_err(|e| unreachable(&e))?;
        let response = tokio::time::timeout(Duration::from_secs(30), read_frame(&mut stream))
            .await
            .map_err(|_| unreachable(&io::Error::new(io::ErrorKind::TimedOut, "rpc timeout")))?
            .map_err(|e| unreachable(&e))?
            .ok_or_else(|| {
                unreachable(&io::Error::new(io::ErrorKind::UnexpectedEof, "rpc closed"))
            })?;
        serde_json::from_slice(&response).map_err(|e| unreachable(&e))
    }
}

impl RaftNetworkFactory<QuneTypeConfig> for TcpNetworkFactory {
    type Network = TcpPeer;

    async fn new_client(
        &mut self,
        target: u64,
        _node: &openraft::impls::BasicNode,
    ) -> Self::Network {
        TcpPeer {
            addr: self.peers.get(&target).cloned().unwrap_or_default(),
        }
    }
}

impl RaftNetworkV2<QuneTypeConfig> for TcpPeer {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<QuneTypeConfig>,
        _option: RPCOption,
    ) -> Result<openraft::raft::AppendResult<QuneTypeConfig>, RPCError<QuneTypeConfig>> {
        match self.call(&RpcRequest::Append(rpc)).await? {
            RpcResponse::Append(result) => Ok(result.map_err(AppendError::from)),
            _ => Err(unreachable(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected rpc response",
            ))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<QuneTypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<QuneTypeConfig>, RPCError<QuneTypeConfig>> {
        match self.call(&RpcRequest::Vote(rpc)).await? {
            RpcResponse::Vote(Ok(response)) => Ok(response),
            RpcResponse::Vote(Err(message)) => Err(unreachable(&io::Error::other(message))),
            _ => Err(unreachable(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected rpc response",
            ))),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<QuneTypeConfig>,
        snapshot: SnapshotOf<QuneTypeConfig, Vec<u8>>,
        _cancel: impl Future<Output = openraft::errors::ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<QuneTypeConfig>, StreamingError<QuneTypeConfig>> {
        let wire = InstallSnapshotWire {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot,
        };
        let response = self
            .call(&RpcRequest::Snapshot(wire))
            .await
            .map_err(|e| match e {
                RPCError::Unreachable(u) => StreamingError::Unreachable(u),
                RPCError::Timeout(t) => StreamingError::Timeout(t),
                RPCError::Network(n) => StreamingError::Network(n),
                RPCError::RemoteError(r) => {
                    StreamingError::Unreachable(Unreachable::new(&io::Error::other(r.to_string())))
                }
            })?;
        match response {
            RpcResponse::Snapshot(Ok(response)) => Ok(response),
            RpcResponse::Snapshot(Err(message)) => {
                Err(streaming_unreachable(&io::Error::other(message)))
            }
            _ => Err(streaming_unreachable(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected rpc response",
            ))),
        }
    }
}

pub async fn spawn_rpc_server(
    raft: QuneRaft,
    addr: &str,
) -> Result<tokio::task::JoinHandle<()>, io::Error> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    Ok(tokio::spawn(async move {
        loop {
            let (mut stream, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(_) => continue,
            };
            let raft = raft.clone();
            tokio::spawn(async move {
                loop {
                    let frame = match read_frame(&mut stream).await {
                        Ok(Some(frame)) => frame,
                        _ => return,
                    };
                    let request: RpcRequest = match serde_json::from_slice(&frame) {
                        Ok(request) => request,
                        Err(_) => return,
                    };
                    let response = match request {
                        RpcRequest::Append(rpc) => {
                            let fallback = rpc
                                .prev_log_id
                                .clone()
                                .or_else(|| rpc.entries.first().map(|e| e.log_id.clone()))
                                .unwrap_or_else(|| {
                                    openraft::log_id::LogId::new(rpc.vote.leader_id().clone(), 0)
                                });
                            let result = raft.append_entries(rpc).await;
                            RpcResponse::Append(match result {
                                Ok(append_result) => append_result.map_err(StreamAppendError::from),
                                Err(_) => Err(StreamAppendError::Conflict(fallback)),
                            })
                        }
                        RpcRequest::Vote(rpc) => {
                            RpcResponse::Vote(raft.vote(rpc).await.map_err(|e| e.to_string()))
                        }
                        RpcRequest::Snapshot(wire) => {
                            let snapshot = Snapshot {
                                meta: wire.meta,
                                snapshot: wire.data,
                            };
                            RpcResponse::Snapshot(
                                raft.install_full_snapshot(wire.vote, snapshot)
                                    .await
                                    .map_err(|e| e.to_string()),
                            )
                        }
                    };
                    let bytes = match serde_json::to_vec(&response) {
                        Ok(bytes) => bytes,
                        Err(_) => return,
                    };
                    if write_frame(&mut stream, &bytes).await.is_err() {
                        return;
                    }
                }
            });
        }
    }))
}
