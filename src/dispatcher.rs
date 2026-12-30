use crate::consumer::InMemoryVisibility;
use crate::frame::RawMessage;
use crate::storage::{
    recover_next_sequence, LogOffset, PartitionId, SegmentConfig, SegmentedLog, StorageError,
};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SequencedMessage {
    pub sequence: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LaneOutcome {
    pub partition: PartitionId,
    pub end_offset: LogOffset,
    pub records_appended: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DispatcherConfig {
    pub lane_count: usize,
    pub lane_capacity: usize,
    pub storage_root: PathBuf,
    pub segment_config: SegmentConfig,
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            lane_count: 4,
            lane_capacity: 256,
            storage_root: PathBuf::from("data"),
            segment_config: SegmentConfig::default(),
        }
    }
}

impl DispatcherConfig {
    pub fn validate(&self) -> Result<(), StorageError> {
        if self.lane_count == 0 || self.lane_capacity == 0 {
            return Err(StorageError::InvalidConfig(
                "lane_count and lane_capacity must be non-zero",
            ));
        }
        self.segment_config.validate()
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
    visibility: Arc<InMemoryVisibility>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, StorageError>>> {
    config
        .validate()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    let mut lane_txs = Vec::with_capacity(config.lane_count);
    let mut lane_handles = Vec::with_capacity(config.lane_count);
    for lane in 0..config.lane_count {
        let partition = PartitionId(lane as u32);
        let (tx, mut rx) = mpsc::channel::<SequencedMessage>(config.lane_capacity);
        lane_txs.push(tx);
        let storage_root = config.storage_root.clone();
        let segment_config = config.segment_config;
        let lane_visibility = visibility.clone();
        lane_handles.push(tokio::spawn(async move {
            let mut log = SegmentedLog::open(&storage_root, partition, segment_config).await?;
            lane_visibility.advance(partition, log.end_offset());
            let start_offset = log.end_offset();
            while let Some(record) = rx.recv().await {
                let position = log
                    .append(record.sequence, &record.key, &record.value)
                    .await?;
                lane_visibility.advance(partition, position.offset.inc());
            }
            Ok(LaneOutcome {
                partition,
                end_offset: log.end_offset(),
                records_appended: log.end_offset().0.saturating_sub(start_offset.0),
            })
        }));
    }
    let scan_root = config.storage_root.clone();
    let scan_lane_count = config.lane_count;
    let scan_config = config.segment_config;
    Ok(tokio::spawn(async move {
        let mut first_error: Option<StorageError> = None;
        let mut sequence: u64 = 0;
        match recover_next_sequence(&scan_root, scan_lane_count, scan_config).await {
            Ok(next) => sequence = next,
            Err(e) => first_error = Some(e),
        }
        if first_error.is_none() {
            while let Some(message) = ingress_rx.recv().await {
                let lane = lane_for_key(&message.key, lane_txs.len());
                let current = sequence;
                match sequence.checked_add(1) {
                    Some(next) => sequence = next,
                    None => {
                        first_error = Some(StorageError::SequenceExhausted);
                        break;
                    }
                }
                let sequenced = SequencedMessage {
                    sequence: current,
                    key: message.key,
                    value: message.value,
                };
                if lane_txs[lane].send(sequenced).await.is_err() {
                    break;
                }
            }
        }
        drop(lane_txs);
        let mut outcomes = Vec::with_capacity(lane_handles.len());
        for handle in lane_handles {
            match handle.await {
                Ok(Ok(outcome)) => outcomes.push(outcome),
                Ok(Err(e)) => {
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
                Err(e) => {
                    if first_error.is_none() {
                        first_error = Some(StorageError::Io(io::Error::other(e.to_string())));
                    }
                }
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(outcomes),
        }
    }))
}
