use crate::commit::{Ack, CommitConfig, CommitJournal, DurableVisibility, JournalEntry};
use crate::frame::RawMessage;
use crate::reorder::{Completion, CompletionEvent, ReorderBuffer, ReorderError};
use crate::storage::{LogOffset, PartitionId, SegmentConfig, SegmentedLog, StorageError};
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SequencedMessage {
    pub sequence: u64,
    pub generation: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LaneOutcome {
    pub partition: PartitionId,
    pub end_offset: LogOffset,
    pub records_appended: u64,
}

#[derive(Debug)]
pub enum DispatchError {
    Storage(StorageError),
    Reorder(ReorderError),
}

impl fmt::Display for DispatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(e) => write!(f, "{e}"),
            Self::Reorder(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for DispatchError {}

impl From<StorageError> for DispatchError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<ReorderError> for DispatchError {
    fn from(error: ReorderError) -> Self {
        Self::Reorder(error)
    }
}

#[derive(Clone, Debug)]
pub struct DispatcherConfig {
    pub lane_count: usize,
    pub lane_capacity: usize,
    pub storage_root: PathBuf,
    pub segment_config: SegmentConfig,
    pub reorder_capacity: usize,
    pub completion_capacity: usize,
    pub commit: CommitConfig,
    pub metrics: Option<Arc<crate::metrics::Metrics>>,
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            lane_count: 4,
            lane_capacity: 256,
            storage_root: PathBuf::from("data"),
            segment_config: SegmentConfig::default(),
            reorder_capacity: 1024,
            completion_capacity: 256,
            commit: CommitConfig::default(),
            metrics: None,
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
        if self.reorder_capacity == 0 || self.completion_capacity == 0 {
            return Err(StorageError::InvalidConfig(
                "reorder_capacity and completion_capacity must be non-zero",
            ));
        }
        self.commit.validate()?;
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

fn lock_buffer(buffer: &Mutex<ReorderBuffer>) -> MutexGuard<'_, ReorderBuffer> {
    buffer
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub fn spawn_dispatcher(
    ingress_rx: mpsc::Receiver<RawMessage>,
    config: DispatcherConfig,
    visibility: Arc<DurableVisibility>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>> {
    spawn_pipeline(ingress_rx, config, visibility, None)
}

pub fn spawn_dispatcher_with_acks(
    ingress_rx: mpsc::Receiver<RawMessage>,
    config: DispatcherConfig,
    visibility: Arc<DurableVisibility>,
    ack_tx: mpsc::Sender<Ack>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>> {
    spawn_pipeline(ingress_rx, config, visibility, Some(ack_tx))
}

fn spawn_pipeline(
    mut ingress_rx: mpsc::Receiver<RawMessage>,
    config: DispatcherConfig,
    visibility: Arc<DurableVisibility>,
    ack_tx: Option<mpsc::Sender<Ack>>,
) -> io::Result<JoinHandle<Result<Vec<LaneOutcome>, DispatchError>>> {
    config
        .validate()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    Ok(tokio::spawn(async move {
        let mut journal = CommitJournal::open(&config.storage_root).await?;
        tracing::info!(
            entries = journal.entry_count(),
            torn_tail_bytes = journal.recovery().torn_tail_truncated_bytes,
            watermark = ?journal.watermark(),
            "commit journal recovered"
        );
        visibility.seed_from_journal(&journal);
        let start_sequence = match journal.watermark() {
            None => 0,
            Some(watermark) => watermark
                .checked_add(1)
                .ok_or(StorageError::SequenceExhausted)?,
        };
        let buffer = Arc::new(Mutex::new(ReorderBuffer::new(
            config.reorder_capacity,
            start_sequence,
        )?));
        let retire_notify = Arc::new(Notify::new());
        let (completion_tx, mut completion_rx) =
            mpsc::channel::<CompletionEvent>(config.completion_capacity);
        let mut lane_txs = Vec::with_capacity(config.lane_count);
        let mut lane_handles = Vec::with_capacity(config.lane_count);
        for lane in 0..config.lane_count {
            let partition = PartitionId(lane as u32);
            let mut log =
                SegmentedLog::open(&config.storage_root, partition, config.segment_config).await?;
            log.truncate_to(journal.visible_end(partition)).await?;
            let start_offset = log.end_offset();
            let (tx, mut rx) = mpsc::channel::<SequencedMessage>(config.lane_capacity);
            lane_txs.push(tx);
            let lane_completion_tx = completion_tx.clone();
            let lane_handle: JoinHandle<Result<LaneOutcome, StorageError>> =
                tokio::spawn(async move {
                    while let Some(record) = rx.recv().await {
                        let position = log
                            .append(record.sequence, &record.key, &record.value)
                            .await?;
                        log.sync_active().await?;
                        let event = CompletionEvent {
                            sequence: record.sequence,
                            generation: record.generation,
                            completion: Completion {
                                partition,
                                visible_end: position.offset.inc(),
                            },
                        };
                        lane_completion_tx.send(event).await.map_err(|_| {
                            StorageError::Io(io::Error::other("completion channel closed"))
                        })?;
                    }
                    Ok(LaneOutcome {
                        partition,
                        end_offset: log.end_offset(),
                        records_appended: log.end_offset().0.saturating_sub(start_offset.0),
                    })
                });
            lane_handles.push(lane_handle);
        }
        drop(completion_tx);
        let coordinator_buffer = buffer.clone();
        let coordinator_notify = retire_notify.clone();
        let coordinator_visibility = visibility.clone();
        let coordinator_metrics = config.metrics.clone();
        let commit_config = config.commit;
        let coordinator_handle = tokio::spawn(async move {
            let mut retired_total: u64 = 0;
            while let Some(first) = completion_rx.recv().await {
                let mut events = vec![first];
                if events.len() < commit_config.max_batch {
                    if commit_config.max_wait.is_zero() {
                        loop {
                            if events.len() >= commit_config.max_batch {
                                break;
                            }
                            match completion_rx.try_recv() {
                                Ok(event) => events.push(event),
                                Err(_) => break,
                            }
                        }
                    } else {
                        while events.len() < commit_config.max_batch {
                            match tokio::time::timeout(commit_config.max_wait, completion_rx.recv())
                                .await
                            {
                                Ok(Some(event)) => events.push(event),
                                _ => break,
                            }
                        }
                    }
                }
                for event in &events {
                    let mut guard = lock_buffer(&coordinator_buffer);
                    guard.complete(event.sequence, event.generation, event.completion)?;
                }
                let mut retired_now = Vec::new();
                loop {
                    let next = {
                        let mut guard = lock_buffer(&coordinator_buffer);
                        guard.retire_next()
                    };
                    let Some(one) = next else { break };
                    retired_now.push(one);
                }
                if !retired_now.is_empty() {
                    let entries: Vec<_> = retired_now.iter().map(JournalEntry::from).collect();
                    journal.append_batch(&entries).await?;
                    if let Some(metrics) = &coordinator_metrics {
                        metrics.inc(&metrics.journal_batches);
                        for _ in &retired_now {
                            metrics.inc(&metrics.records_retired);
                        }
                    }
                    for one in &retired_now {
                        coordinator_visibility.advance_sequence(
                            one.completion.partition,
                            one.completion.visible_end,
                            one.sequence,
                        );
                    }
                    if let Some(ack_sink) = &ack_tx {
                        for one in &retired_now {
                            ack_sink
                                .send(Ack {
                                    sequence: one.sequence,
                                })
                                .await
                                .map_err(|_| {
                                    StorageError::Io(io::Error::other("ack channel closed"))
                                })?;
                        }
                    }
                    retired_total += retired_now.len() as u64;
                }
                coordinator_notify.notify_waiters();
            }
            loop {
                let next = {
                    let mut guard = lock_buffer(&coordinator_buffer);
                    guard.retire_next()
                };
                let Some(one) = next else { break };
                let entry = JournalEntry::from(&one);
                journal.append_batch(std::slice::from_ref(&entry)).await?;
                if let Some(metrics) = &coordinator_metrics {
                    metrics.inc(&metrics.journal_batches);
                    metrics.inc(&metrics.records_retired);
                }
                coordinator_visibility.advance_sequence(
                    one.completion.partition,
                    one.completion.visible_end,
                    one.sequence,
                );
                if let Some(ack_sink) = &ack_tx {
                    ack_sink
                        .send(Ack {
                            sequence: one.sequence,
                        })
                        .await
                        .map_err(|_| StorageError::Io(io::Error::other("ack channel closed")))?;
                }
                retired_total += 1;
            }
            lock_buffer(&coordinator_buffer).finish()?;
            Ok::<u64, DispatchError>(retired_total)
        });
        let mut first_error: Option<DispatchError> = None;
        let mut sequence = start_sequence;
        'ingress: while let Some(message) = ingress_rx.recv().await {
            let lane = lane_for_key(&message.key, lane_txs.len());
            let current = sequence;
            let generation = loop {
                let notified = retire_notify.notified();
                tokio::pin!(notified);
                let admission = lock_buffer(&buffer).try_admit(current);
                match admission {
                    Ok(admission) => break admission.generation,
                    Err(ReorderError::WindowFull { .. }) => {
                        notified.await;
                    }
                    Err(e) => {
                        first_error = Some(e.into());
                        break 'ingress;
                    }
                }
            };
            if let Some(metrics) = &config.metrics {
                metrics.inc(&metrics.records_admitted);
            }
            if let Some(next) = current.checked_add(1) {
                sequence = next;
            }
            let sequenced = SequencedMessage {
                sequence: current,
                generation,
                key: message.key,
                value: message.value,
            };
            if lane_txs[lane].send(sequenced).await.is_err() {
                break;
            }
        }
        drop(lane_txs);
        let mut outcomes = Vec::with_capacity(lane_handles.len());
        for handle in lane_handles {
            match handle.await {
                Ok(Ok(outcome)) => outcomes.push(outcome),
                Ok(Err(e)) => {
                    if first_error.is_none() {
                        first_error = Some(e.into());
                    }
                }
                Err(e) => {
                    if first_error.is_none() {
                        first_error =
                            Some(StorageError::Io(io::Error::other(e.to_string())).into());
                    }
                }
            }
        }
        match coordinator_handle.await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
            Err(e) => {
                if first_error.is_none() {
                    first_error = Some(StorageError::Io(io::Error::other(e.to_string())).into());
                }
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(outcomes),
        }
    }))
}
