pub mod log_store;
pub mod network;
pub mod state_machine;

use crate::consumer::VisibilityBoundary;
use crate::storage::{PartitionId, SegmentConfig};
use openraft::impls::BasicNode;
use openraft::rt::watch::WatchReceiver;
use openraft::Instant;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

openraft::declare_raft_types!(
    pub QuneTypeConfig:
        D = ReplRequest,
        R = ReplResponse,
        NodeId = u64,
);

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum ReplRequest {
    Produce {
        partition: u32,
        key: Vec<u8>,
        value: Vec<u8>,
        producer: Option<(u16, u64)>,
    },
    Consumer {
        frame: Vec<u8>,
    },
    Dlq {
        frame: Vec<u8>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum ReplResponse {
    Produce {
        sequence: u64,
        offset: u64,
        duplicate: bool,
    },
    Ok,
}

impl std::fmt::Display for ReplRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Produce {
                partition,
                producer,
                ..
            } => {
                write!(f, "Produce(partition={partition}, producer={producer:?})")
            }
            Self::Consumer { .. } => write!(f, "Consumer"),
            Self::Dlq { .. } => write!(f, "Dlq"),
        }
    }
}

impl std::fmt::Display for ReplResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Produce {
                sequence,
                offset,
                duplicate,
            } => write!(
                f,
                "Produce(sequence={sequence}, offset={offset}, duplicate={duplicate})"
            ),
            Self::Ok => write!(f, "Ok"),
        }
    }
}

impl ReplRequest {
    pub fn produce(
        partition: PartitionId,
        key: Vec<u8>,
        value: Vec<u8>,
        producer: Option<(u16, u64)>,
    ) -> Self {
        Self::Produce {
            partition: partition.0,
            key,
            value,
            producer,
        }
    }
}

pub type QuneRaft = openraft::Raft<QuneTypeConfig, state_machine::QuneStateMachine>;

#[derive(Clone, Debug)]
pub struct ClusterConfig {
    pub node_id: u64,
    pub peers: BTreeMap<u64, String>,
    pub rpc_addr: String,
    pub root: PathBuf,
    pub segment_config: SegmentConfig,
    pub partition_count: usize,
}

pub struct ClusterNode {
    pub raft: QuneRaft,
    pub state_machine: state_machine::QuneStateMachine,
    pub config: ClusterConfig,
    rpc_task: tokio::task::JoinHandle<()>,
}

impl ClusterNode {
    pub fn is_leader(&self) -> bool {
        self.raft.is_leader()
    }

    pub fn leader_id(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().current_leader
    }

    pub async fn propose(&self, request: ReplRequest) -> Result<ReplResponse, String> {
        let response = self
            .raft
            .client_write(request)
            .await
            .map_err(|e| e.to_string())?;
        Ok(response.data)
    }

    pub async fn replicated_visible_end(&self, partition: PartitionId) -> u64 {
        self.state_machine.replicated_visible_end(partition).await
    }

    pub fn quorum_available(&self) -> bool {
        if !self.is_leader() {
            return false;
        }
        if self.config.peers.len() <= 1 {
            return true;
        }
        match self.raft.metrics().borrow_watched().last_quorum_acked {
            Some(acked_at) => acked_at.elapsed() < Duration::from_secs(3),
            None => false,
        }
    }

    pub async fn applied_watermark(&self) -> Option<u64> {
        self.state_machine.applied_watermark().await
    }

    pub async fn shutdown(&mut self) {
        self.rpc_task.abort();
        let _ = self.raft.shutdown().await;
    }
}

pub async fn start_cluster_node(
    config: ClusterConfig,
    visibility: Arc<crate::commit::DurableVisibility>,
    initialize: bool,
) -> Result<ClusterNode, Box<dyn std::error::Error + Send + Sync>> {
    let state_machine = state_machine::QuneStateMachine::open(
        &config.root,
        config.segment_config,
        config.partition_count,
        visibility,
    )
    .await?;
    let log_store = log_store::FileLogStore::open(&config.root).await?;
    let factory = network::TcpNetworkFactory::new(config.peers.clone());
    let raft_config = Arc::new(openraft::Config {
        heartbeat_interval: 500,
        election_timeout_min: 1200,
        election_timeout_max: 2400,
        ..Default::default()
    });
    let raft = QuneRaft::new(
        config.node_id,
        raft_config,
        factory,
        log_store,
        state_machine.clone(),
    )
    .await
    .map_err(|e| io::Error::other(e.to_string()))?;
    let rpc_task = network::spawn_rpc_server(raft.clone(), &config.rpc_addr).await?;
    if initialize {
        let members: BTreeMap<u64, BasicNode> = config
            .peers
            .iter()
            .map(|(id, addr)| (*id, BasicNode::new(addr.clone())))
            .collect();
        raft.initialize(members)
            .await
            .map_err(|e| io::Error::other(e.to_string()))?;
    }
    Ok(ClusterNode {
        raft,
        state_machine,
        config,
        rpc_task,
    })
}

pub fn visibility_arc(
    visibility: &Arc<crate::commit::DurableVisibility>,
) -> Arc<dyn VisibilityBoundary> {
    visibility.clone()
}
