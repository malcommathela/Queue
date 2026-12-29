use crate::frame::RawMessage;
use std::io;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SequencedMessage {
    pub sequence: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DispatcherConfig {
    pub lane_count: usize,
    pub lane_capacity: usize,
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            lane_count: 4,
            lane_capacity: 256,
        }
    }
}

impl DispatcherConfig {
    pub fn validate(&self) -> io::Result<()> {
        if self.lane_count == 0 || self.lane_capacity == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "lane_count and lane_capacity must be non-zero",
            ));
        }
        Ok(())
    }
}

pub const DEFAULT_INGRESS_CAPACITY: usize = 1024;

pub fn lane_for_key(key: &[u8], lane_count: usize) -> usize {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in key {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash % lane_count as u64) as usize
}

pub fn spawn_dispatcher(
    mut ingress_rx: mpsc::Receiver<RawMessage>,
    config: DispatcherConfig,
) -> io::Result<JoinHandle<Vec<Vec<SequencedMessage>>>> {
    config.validate()?;
    let mut lane_txs = Vec::with_capacity(config.lane_count);
    let mut lane_handles = Vec::with_capacity(config.lane_count);
    for _ in 0..config.lane_count {
        let (tx, mut rx) = mpsc::channel::<SequencedMessage>(config.lane_capacity);
        lane_txs.push(tx);
        lane_handles.push(tokio::spawn(async move {
            let mut records = Vec::new();
            while let Some(record) = rx.recv().await {
                records.push(record);
            }
            records
        }));
    }
    Ok(tokio::spawn(async move {
        let mut sequence: u64 = 0;
        while let Some(message) = ingress_rx.recv().await {
            let lane = lane_for_key(&message.key, lane_txs.len());
            let sequenced = SequencedMessage {
                sequence,
                key: message.key,
                value: message.value,
            };
            sequence = sequence.wrapping_add(1);
            if lane_txs[lane].send(sequenced).await.is_err() {
                break;
            }
        }
        drop(lane_txs);
        let mut lanes = Vec::with_capacity(lane_handles.len());
        for handle in lane_handles {
            lanes.push(handle.await.unwrap_or_default());
        }
        lanes
    }))
}
