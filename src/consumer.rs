use crate::storage::{
    crc32, LogOffset, LogReader, PartitionId, SegmentConfig, StorageError, StoredRecord,
};
use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWriteExt;

pub const OFFSET_FORMAT_VERSION: u8 = 1;
const OFFSET_FILE_BYTES: usize = 13;

pub trait VisibilityBoundary: Send + Sync {
    fn visible_end(&self, partition: PartitionId) -> LogOffset;
}

#[derive(Debug, Default)]
pub struct InMemoryVisibility {
    ends: Mutex<HashMap<PartitionId, LogOffset>>,
}

impl InMemoryVisibility {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn advance(&self, partition: PartitionId, end: LogOffset) {
        let mut ends = self.ends.lock().unwrap();
        let entry = ends.entry(partition).or_insert(LogOffset::ZERO);
        if end > *entry {
            *entry = end;
        }
    }
}

impl VisibilityBoundary for InMemoryVisibility {
    fn visible_end(&self, partition: PartitionId) -> LogOffset {
        self.ends
            .lock()
            .unwrap()
            .get(&partition)
            .copied()
            .unwrap_or(LogOffset::ZERO)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct GroupId(String);

impl GroupId {
    pub fn new(value: &str) -> Result<Self, StorageError> {
        if value.is_empty() || value.len() > 64 || value == "." || value == ".." {
            return Err(StorageError::InvalidGroupId);
        }
        if !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(StorageError::InvalidGroupId);
        }
        Ok(Self(value.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for GroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

fn offsets_dir(root: &Path, group: &GroupId) -> PathBuf {
    root.join("offsets").join(group.as_str())
}

fn offset_path(root: &Path, group: &GroupId, partition: PartitionId) -> PathBuf {
    offsets_dir(root, group).join(format!("{}.offset", partition.dir_name()))
}

fn encode_offset(offset: LogOffset) -> [u8; OFFSET_FILE_BYTES] {
    let mut out = [0u8; OFFSET_FILE_BYTES];
    out[0] = OFFSET_FORMAT_VERSION;
    out[1..9].copy_from_slice(&offset.0.to_be_bytes());
    let crc = crc32(&out[..9]);
    out[9..13].copy_from_slice(&crc.to_be_bytes());
    out
}

pub async fn load_committed(
    root: &Path,
    group: &GroupId,
    partition: PartitionId,
) -> Result<LogOffset, StorageError> {
    let path = offset_path(root, group, partition);
    let bytes = match tokio::fs::read(&path).await {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(LogOffset::ZERO),
        Err(e) => return Err(e.into()),
    };
    if bytes.len() != OFFSET_FILE_BYTES {
        return Err(StorageError::Corruption {
            path,
            byte_offset: 0,
            reason: "offset file has invalid length",
        });
    }
    if bytes[0] != OFFSET_FORMAT_VERSION {
        return Err(StorageError::UnsupportedVersion {
            path,
            byte_offset: 0,
            found: bytes[0],
        });
    }
    let stored_crc = u32::from_be_bytes(bytes[9..13].try_into().unwrap());
    if crc32(&bytes[..9]) != stored_crc {
        return Err(StorageError::Corruption {
            path,
            byte_offset: 9,
            reason: "offset crc32 mismatch",
        });
    }
    Ok(LogOffset(u64::from_be_bytes(
        bytes[1..9].try_into().unwrap(),
    )))
}

pub async fn load_committed_if_present(
    root: &Path,
    group: &GroupId,
    partition: PartitionId,
) -> Result<Option<LogOffset>, StorageError> {
    if !offset_path(root, group, partition).exists() {
        return Ok(None);
    }
    Ok(Some(load_committed(root, group, partition).await?))
}

pub async fn list_legacy_committed(
    root: &Path,
    partition: PartitionId,
) -> Result<Vec<(GroupId, LogOffset)>, StorageError> {
    let base = root.join("offsets");
    let mut entries = match tokio::fs::read_dir(&base).await {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut out = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Ok(group) = GroupId::new(name) else {
            continue;
        };
        if let Some(offset) = load_committed_if_present(root, &group, partition).await? {
            out.push((group, offset));
        }
    }
    out.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
    Ok(out)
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

pub async fn persist_committed(
    root: &Path,
    group: &GroupId,
    partition: PartitionId,
    offset: LogOffset,
) -> Result<(), StorageError> {
    let dir = offsets_dir(root, group);
    tokio::fs::create_dir_all(&dir).await?;
    let final_path = offset_path(root, group, partition);
    static TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tmp_path = dir.join(format!(
        "{}.offset.tmp-{}-{}",
        partition.dir_name(),
        std::process::id(),
        TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    {
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)
            .await?;
        file.write_all(&encode_offset(offset)).await?;
        file.sync_all().await?;
    }
    tokio::fs::rename(&tmp_path, &final_path).await?;
    sync_dir(&dir).await?;
    Ok(())
}

pub struct GroupReader {
    group: GroupId,
    partition: PartitionId,
    root: PathBuf,
    reader: LogReader,
    visibility: Arc<dyn VisibilityBoundary>,
    committed: LogOffset,
}

impl GroupReader {
    pub async fn open(
        root: &Path,
        group: GroupId,
        partition: PartitionId,
        visibility: Arc<dyn VisibilityBoundary>,
        segment_config: SegmentConfig,
    ) -> Result<Self, StorageError> {
        let committed = load_committed(root, &group, partition).await?;
        let reader = LogReader::open(root, partition, segment_config, committed).await?;
        Ok(Self {
            group,
            partition,
            root: root.to_path_buf(),
            reader,
            visibility,
            committed,
        })
    }

    pub fn group(&self) -> &GroupId {
        &self.group
    }

    pub fn partition(&self) -> PartitionId {
        self.partition
    }

    pub fn committed_offset(&self) -> LogOffset {
        self.committed
    }

    pub fn position(&self) -> LogOffset {
        self.reader.next_offset()
    }

    pub fn lag(&self) -> LogOffset {
        let visible = self.visibility.visible_end(self.partition);
        LogOffset(visible.0.saturating_sub(self.committed.0))
    }

    pub async fn next_record(&mut self) -> Result<Option<StoredRecord>, StorageError> {
        if self.position() >= self.visibility.visible_end(self.partition) {
            return Ok(None);
        }
        self.reader.next_record().await
    }

    pub async fn commit(&mut self, offset: LogOffset) -> Result<(), StorageError> {
        if offset < self.committed {
            return Err(StorageError::OffsetRegression {
                committed: self.committed,
                attempted: offset,
            });
        }
        if offset > self.position() {
            return Err(StorageError::OffsetBeyondDelivered {
                attempted: offset,
                delivered_through: self.position(),
            });
        }
        if offset == self.committed {
            return Ok(());
        }
        persist_committed(&self.root, &self.group, self.partition, offset).await?;
        self.committed = offset;
        Ok(())
    }

    pub async fn commit_through(&mut self, record: &StoredRecord) -> Result<(), StorageError> {
        self.commit(record.offset.inc()).await
    }
}
