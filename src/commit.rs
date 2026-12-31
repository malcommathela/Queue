use crate::consumer::VisibilityBoundary;
use crate::reorder::Retired;
use crate::storage::{crc32, LogOffset, PartitionId, StorageError};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const JOURNAL_VERSION: u8 = 1;
pub const JOURNAL_FILE_NAME: &str = "commit.journal";
const ENTRY_LEN_BYTES: usize = 4;
const ENTRY_FIXED_AFTER_LEN: usize = 1 + 4 + 8 + 4 + 8 + 8;
pub const ENTRY_BYTES: usize = ENTRY_LEN_BYTES + ENTRY_FIXED_AFTER_LEN;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitConfig {
    pub max_batch: usize,
    pub max_wait: Duration,
    /// Opt-in bounded adaptation (Issue #14). `false` (the default, and what
    /// struct-literal callers omitting the field get via `..Default::default()`
    /// — note: exhaustive literals must now name it) preserves exact
    /// pre-#14 collect-until-full-or-deadline semantics.
    pub adaptive: bool,
}

impl Default for CommitConfig {
    fn default() -> Self {
        Self {
            max_batch: 64,
            max_wait: Duration::ZERO,
            adaptive: false,
        }
    }
}

impl CommitConfig {
    /// Adaptive behaviour is opt-in (Issue #14): default `false` preserves
    /// the pre-#14 exact semantics for existing callers/tests.
    pub fn policy(&self) -> crate::batching::BatchPolicy {
        crate::batching::BatchPolicy::new(self.max_batch, self.max_wait, self.adaptive)
    }

    pub fn validate(&self) -> Result<(), StorageError> {
        // Bounds (batch 1..=1024, wait <= 10s) are in the &'static messages
        // returned by BatchPolicy::validate.
        self.policy().validate()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalEntry {
    pub sequence: u64,
    pub partition: PartitionId,
    pub offset: LogOffset,
    pub visible_end: LogOffset,
}

impl From<&Retired> for JournalEntry {
    fn from(retired: &Retired) -> Self {
        Self {
            sequence: retired.sequence,
            partition: retired.completion.partition,
            offset: LogOffset(retired.completion.visible_end.0.saturating_sub(1)),
            visible_end: retired.completion.visible_end,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Ack {
    pub sequence: u64,
}

/// Ingress unit for the v2-aware pipeline: a message plus (optionally) the
/// producer identity used for dedup. `None` identity = legacy v1 message.
#[derive(Debug)]
pub struct IngressMessage {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub producer: Option<(u16, u64)>, // (producer_id, producer_seq)
    /// Reply channel for the durable ack (v2 produce only).
    pub resp: Option<tokio::sync::oneshot::Sender<IngressAck>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IngressAck {
    pub global_sequence: u64,
    /// 0 committed, 1 duplicate, 2 out-of-order, 3 error
    pub status: u8,
}

#[derive(Debug, Default)]
pub struct DurableVisibility {
    ends: Mutex<HashMap<PartitionId, LogOffset>>,
    watermark: Mutex<Option<u64>>,
}

impl DurableVisibility {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn advance(&self, partition: PartitionId, end: LogOffset) {
        let mut ends = self.ends.lock().unwrap_or_else(|p| p.into_inner());
        let entry = ends.entry(partition).or_insert(LogOffset::ZERO);
        if end > *entry {
            *entry = end;
        }
    }

    pub fn advance_sequence(&self, partition: PartitionId, end: LogOffset, sequence: u64) {
        self.advance(partition, end);
        let mut watermark = self.watermark.lock().unwrap_or_else(|p| p.into_inner());
        *watermark = Some(match *watermark {
            Some(current) => current.max(sequence),
            None => sequence,
        });
    }

    pub fn seed_from_journal(&self, journal: &CommitJournal) {
        for (partition, end) in journal.ends() {
            self.advance(partition, end);
        }
        if let Some(watermark) = journal.watermark() {
            let mut stored = self.watermark.lock().unwrap_or_else(|p| p.into_inner());
            *stored = Some(watermark);
        }
    }

    pub fn watermark(&self) -> Option<u64> {
        *self.watermark.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl VisibilityBoundary for DurableVisibility {
    fn visible_end(&self, partition: PartitionId) -> LogOffset {
        self.ends
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&partition)
            .copied()
            .unwrap_or(LogOffset::ZERO)
    }
}

pub fn encode_entry(entry: &JournalEntry) -> Vec<u8> {
    let mut crc_data = Vec::with_capacity(ENTRY_FIXED_AFTER_LEN - 4);
    crc_data.push(JOURNAL_VERSION);
    crc_data.extend_from_slice(&entry.sequence.to_be_bytes());
    crc_data.extend_from_slice(&entry.partition.0.to_be_bytes());
    crc_data.extend_from_slice(&entry.offset.0.to_be_bytes());
    crc_data.extend_from_slice(&entry.visible_end.0.to_be_bytes());
    let crc = crc32(&crc_data);
    let mut out = Vec::with_capacity(ENTRY_BYTES);
    out.extend_from_slice(&(ENTRY_FIXED_AFTER_LEN as u32).to_be_bytes());
    out.extend_from_slice(&crc_data[..1]);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&crc_data[1..]);
    out
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct JournalRecovery {
    pub entries_recovered: u64,
    pub torn_tail_truncated_bytes: u64,
}

pub struct CommitJournal {
    path: PathBuf,
    file: Option<File>,
    watermark: Option<u64>,
    ends: HashMap<PartitionId, LogOffset>,
    entry_count: u64,
    recovery: JournalRecovery,
}

async fn sync_dir(dir: &Path) -> Result<(), StorageError> {
    #[cfg(unix)]
    {
        tokio::fs::File::open(dir).await?.sync_all().await?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

impl CommitJournal {
    pub async fn open(root: &Path) -> Result<Self, StorageError> {
        tokio::fs::create_dir_all(root).await?;
        let path = root.join(JOURNAL_FILE_NAME);
        let existed = path.exists();
        let mut journal = Self {
            path: path.clone(),
            file: None,
            watermark: None,
            ends: HashMap::new(),
            entry_count: 0,
            recovery: JournalRecovery::default(),
        };
        if !existed {
            File::create(&path).await?;
            if let Some(parent) = path.parent() {
                sync_dir(parent).await?;
            }
            journal.file = Some(
                tokio::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .await?,
            );
            return Ok(journal);
        }
        let file_len = tokio::fs::metadata(&path).await?.len();
        let mut file = File::open(&path).await?;
        let mut offset: u64 = 0;
        let mut expected_sequence: Option<u64> = None;
        let mut torn: Option<u64> = None;
        loop {
            let remaining = file_len - offset;
            if remaining == 0 {
                break;
            }
            if remaining < ENTRY_BYTES as u64 {
                torn = Some(offset);
                break;
            }
            let mut buf = [0u8; ENTRY_BYTES];
            let mut filled = 0;
            while filled < buf.len() {
                match file.read(&mut buf[filled..]).await {
                    Ok(0) => break,
                    Ok(n) => filled += n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            if filled < buf.len() {
                torn = Some(offset);
                break;
            }
            let entry_len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
            let is_final = offset + ENTRY_BYTES as u64 >= file_len;
            if entry_len != ENTRY_FIXED_AFTER_LEN {
                if is_final {
                    torn = Some(offset);
                    break;
                }
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "journal entry length invalid",
                });
            }
            let version = buf[4];
            let stored_crc = u32::from_be_bytes(buf[5..9].try_into().unwrap());
            let mut crc_data = Vec::with_capacity(ENTRY_FIXED_AFTER_LEN - 4);
            crc_data.push(version);
            crc_data.extend_from_slice(&buf[9..ENTRY_BYTES]);
            if version != JOURNAL_VERSION {
                if is_final {
                    torn = Some(offset);
                    break;
                }
                return Err(StorageError::UnsupportedVersion {
                    path: path.clone(),
                    byte_offset: offset,
                    found: version,
                });
            }
            if crc32(&crc_data) != stored_crc {
                if is_final {
                    torn = Some(offset);
                    break;
                }
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "journal crc32 mismatch",
                });
            }
            let entry = JournalEntry {
                sequence: u64::from_be_bytes(buf[9..17].try_into().unwrap()),
                partition: PartitionId(u32::from_be_bytes(buf[17..21].try_into().unwrap())),
                offset: LogOffset(u64::from_be_bytes(buf[21..29].try_into().unwrap())),
                visible_end: LogOffset(u64::from_be_bytes(buf[29..37].try_into().unwrap())),
            };
            if entry.visible_end != entry.offset.inc() {
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "journal visible_end inconsistent with offset",
                });
            }
            if let Some(expected) = expected_sequence {
                if entry.sequence != expected {
                    return Err(StorageError::Corruption {
                        path: path.clone(),
                        byte_offset: offset,
                        reason: "journal sequences are not contiguous",
                    });
                }
            }
            let previous_end = journal
                .ends
                .get(&entry.partition)
                .copied()
                .unwrap_or(LogOffset::ZERO);
            if entry.offset != previous_end {
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "journal offset inconsistent with partition end",
                });
            }
            expected_sequence = Some(entry.sequence.checked_add(1).ok_or(
                StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: offset,
                    reason: "journal sequence overflow",
                },
            )?);
            journal.watermark = Some(entry.sequence);
            journal.ends.insert(entry.partition, entry.visible_end);
            journal.entry_count += 1;
            offset += ENTRY_BYTES as u64;
        }
        journal.recovery.entries_recovered = journal.entry_count;
        if let Some(valid_end) = torn {
            journal.recovery.torn_tail_truncated_bytes = file_len - valid_end;
            tokio::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .await?
                .set_len(valid_end)
                .await?;
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .await?;
            file.sync_all().await?;
        }
        journal.file = Some(
            tokio::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .await?,
        );
        Ok(journal)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn watermark(&self) -> Option<u64> {
        self.watermark
    }

    pub fn visible_end(&self, partition: PartitionId) -> LogOffset {
        self.ends
            .get(&partition)
            .copied()
            .unwrap_or(LogOffset::ZERO)
    }

    pub fn ends(&self) -> Vec<(PartitionId, LogOffset)> {
        self.ends.iter().map(|(p, e)| (*p, *e)).collect()
    }

    pub fn entry_count(&self) -> u64 {
        self.entry_count
    }

    pub fn recovery(&self) -> JournalRecovery {
        self.recovery
    }

    pub async fn append_batch(&mut self, entries: &[JournalEntry]) -> Result<(), StorageError> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut expected = match self.watermark {
            None => entries[0].sequence,
            Some(current) => current
                .checked_add(1)
                .ok_or(StorageError::SequenceExhausted)?,
        };
        let mut simulated_ends = self.ends.clone();
        for entry in entries {
            if entry.sequence != expected {
                return Err(StorageError::Corruption {
                    path: self.path.clone(),
                    byte_offset: self.entry_count * ENTRY_BYTES as u64,
                    reason: "journal append sequence is not contiguous",
                });
            }
            if entry.visible_end != entry.offset.inc() {
                return Err(StorageError::Corruption {
                    path: self.path.clone(),
                    byte_offset: self.entry_count * ENTRY_BYTES as u64,
                    reason: "journal append visible_end inconsistent with offset",
                });
            }
            let previous_end = simulated_ends
                .get(&entry.partition)
                .copied()
                .unwrap_or(LogOffset::ZERO);
            if entry.offset != previous_end {
                return Err(StorageError::Corruption {
                    path: self.path.clone(),
                    byte_offset: self.entry_count * ENTRY_BYTES as u64,
                    reason: "journal append offset inconsistent with partition end",
                });
            }
            simulated_ends.insert(entry.partition, entry.visible_end);
            expected = entry
                .sequence
                .checked_add(1)
                .ok_or(StorageError::SequenceExhausted)?;
        }
        let mut bytes = Vec::with_capacity(entries.len() * ENTRY_BYTES);
        for entry in entries {
            bytes.extend_from_slice(&encode_entry(entry));
        }
        let file = self.file.as_mut().unwrap();
        file.write_all(&bytes).await?;
        file.sync_all().await?;
        for entry in entries {
            self.ends.insert(entry.partition, entry.visible_end);
            self.watermark = Some(entry.sequence);
            self.entry_count += 1;
        }
        Ok(())
    }
}
