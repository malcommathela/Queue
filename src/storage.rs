use crate::frame::MAX_FRAME_SIZE;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom};

pub const FORMAT_VERSION: u8 = 1;
pub const DEFAULT_MAX_SEGMENT_SIZE: u64 = 64 << 20;
pub const DEFAULT_MAX_RECORD_SIZE: usize = MAX_FRAME_SIZE + 64;
pub const RECORD_LEN_BYTES: usize = 4;
pub const RECORD_HEADER_BYTES: usize = 25;
pub const RECORD_FIXED_AFTER_LEN: usize = 21;

const CRC_TABLE: [u32; 256] = make_crc_table();

const fn make_crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                0xEDB8_8320 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
}

pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc = CRC_TABLE[((crc ^ u32::from(byte)) & 0xFF) as usize] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct LogOffset(pub u64);

impl LogOffset {
    pub const ZERO: Self = Self(0);

    pub fn inc(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

impl fmt::Display for LogOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PartitionId(pub u32);

impl PartitionId {
    pub fn dir_name(self) -> String {
        format!("partition-{:06}", self.0)
    }

    pub fn path_in(self, root: &Path) -> PathBuf {
        root.join(self.dir_name())
    }
}

impl fmt::Display for PartitionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "partition-{:06}", self.0)
    }
}

#[derive(Debug)]
pub enum StorageError {
    Io(io::Error),
    InvalidConfig(&'static str),
    EmptyKey,
    RecordTooLarge {
        len: usize,
        max: usize,
    },
    Corruption {
        path: PathBuf,
        byte_offset: u64,
        reason: &'static str,
    },
    UnsupportedVersion {
        path: PathBuf,
        byte_offset: u64,
        found: u8,
    },
    InvalidGroupId,
    OffsetOutOfRange {
        offset: LogOffset,
        start: LogOffset,
        end: LogOffset,
    },
    OffsetRegression {
        committed: LogOffset,
        attempted: LogOffset,
    },
    OffsetBeyondDelivered {
        attempted: LogOffset,
        delivered_through: LogOffset,
    },
    SequenceExhausted,
    PartitionCountChanged {
        existing: usize,
        requested: usize,
    },
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "storage io error: {e}"),
            Self::InvalidConfig(reason) => write!(f, "invalid storage config: {reason}"),
            Self::EmptyKey => write!(f, "record key must not be empty"),
            Self::RecordTooLarge { len, max } => {
                write!(f, "record length {len} exceeds maximum {max}")
            }
            Self::Corruption {
                path,
                byte_offset,
                reason,
            } => {
                write!(
                    f,
                    "corruption in {} at byte {byte_offset}: {reason}",
                    path.display()
                )
            }
            Self::UnsupportedVersion {
                path,
                byte_offset,
                found,
            } => {
                write!(
                    f,
                    "unsupported record version {found} in {} at byte {byte_offset}",
                    path.display()
                )
            }
            Self::InvalidGroupId => write!(f, "invalid consumer group id"),
            Self::OffsetOutOfRange { offset, start, end } => {
                write!(
                    f,
                    "offset {offset} out of range, retained start is {start}, log end is {end}"
                )
            }
            Self::OffsetRegression {
                committed,
                attempted,
            } => {
                write!(f, "offset regression from {committed} to {attempted}")
            }
            Self::OffsetBeyondDelivered {
                attempted,
                delivered_through,
            } => {
                write!(f, "cannot commit offset {attempted} beyond delivered records through {delivered_through}")
            }
            Self::SequenceExhausted => write!(f, "global producer sequence exhausted"),
            Self::PartitionCountChanged {
                existing,
                requested,
            } => write!(
                f,
                "partition count changed from {existing} to {requested}; changing partition count on existing data requires the documented migration procedure"
            ),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for StorageError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SegmentConfig {
    pub max_segment_size: u64,
    pub max_segment_age: Option<Duration>,
    pub max_record_size: usize,
}

impl Default for SegmentConfig {
    fn default() -> Self {
        Self {
            max_segment_size: DEFAULT_MAX_SEGMENT_SIZE,
            max_segment_age: None,
            max_record_size: DEFAULT_MAX_RECORD_SIZE,
        }
    }
}

impl SegmentConfig {
    pub fn validate(&self) -> Result<(), StorageError> {
        if self.max_segment_size < RECORD_HEADER_BYTES as u64 {
            return Err(StorageError::InvalidConfig(
                "max_segment_size smaller than a record header",
            ));
        }
        if self.max_record_size <= RECORD_HEADER_BYTES {
            return Err(StorageError::InvalidConfig(
                "max_record_size smaller than a record header",
            ));
        }
        if matches!(self.max_segment_age, Some(age) if age.is_zero()) {
            return Err(StorageError::InvalidConfig(
                "max_segment_age must be non-zero when set",
            ));
        }
        Ok(())
    }
}

pub const RETENTION_MANIFEST_FILE: &str = "retention.manifest";
const MANIFEST_VERSION: u8 = 1;
const MANIFEST_BYTES: usize = 1 + 8 + 1 + 8 + 8 + 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PendingDelete {
    pub base: LogOffset,
    pub target_start: LogOffset,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RetentionManifest {
    pub retained_start: LogOffset,
    pub pending_delete: Option<PendingDelete>,
}

fn manifest_corruption(path: &Path, reason: &'static str) -> StorageError {
    StorageError::Corruption {
        path: path.to_path_buf(),
        byte_offset: 0,
        reason,
    }
}

pub async fn load_retention_manifest(dir: &Path) -> Result<RetentionManifest, StorageError> {
    let path = dir.join(RETENTION_MANIFEST_FILE);
    let bytes = match tokio::fs::read(&path).await {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(RetentionManifest::default()),
        Err(e) => return Err(e.into()),
    };
    if bytes.len() != MANIFEST_BYTES {
        return Err(manifest_corruption(
            &path,
            "retention manifest has invalid length",
        ));
    }
    if bytes[0] != MANIFEST_VERSION {
        return Err(StorageError::UnsupportedVersion {
            path,
            byte_offset: 0,
            found: bytes[0],
        });
    }
    let stored_crc = u32::from_be_bytes(bytes[26..30].try_into().unwrap());
    if crc32(&bytes[..26]) != stored_crc {
        return Err(manifest_corruption(
            &path,
            "retention manifest crc32 mismatch",
        ));
    }
    let retained_start = LogOffset(u64::from_be_bytes(bytes[1..9].try_into().unwrap()));
    let pending_delete = match bytes[9] {
        0 => None,
        1 => Some(PendingDelete {
            base: LogOffset(u64::from_be_bytes(bytes[10..18].try_into().unwrap())),
            target_start: LogOffset(u64::from_be_bytes(bytes[18..26].try_into().unwrap())),
        }),
        _ => {
            return Err(manifest_corruption(
                &path,
                "retention manifest pending flag invalid",
            ))
        }
    };
    if let Some(pending) = pending_delete {
        if pending.target_start <= pending.base || pending.base < retained_start {
            return Err(manifest_corruption(
                &path,
                "retention manifest pending delete inconsistent",
            ));
        }
    }
    Ok(RetentionManifest {
        retained_start,
        pending_delete,
    })
}

pub async fn sync_parent_dir(dir: &Path) -> Result<(), StorageError> {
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

pub async fn persist_retention_manifest(
    dir: &Path,
    manifest: &RetentionManifest,
) -> Result<(), StorageError> {
    tokio::fs::create_dir_all(dir).await?;
    let mut bytes = Vec::with_capacity(MANIFEST_BYTES);
    bytes.push(MANIFEST_VERSION);
    bytes.extend_from_slice(&manifest.retained_start.0.to_be_bytes());
    match manifest.pending_delete {
        None => {
            bytes.push(0);
            bytes.extend_from_slice(&[0u8; 16]);
        }
        Some(pending) => {
            bytes.push(1);
            bytes.extend_from_slice(&pending.base.0.to_be_bytes());
            bytes.extend_from_slice(&pending.target_start.0.to_be_bytes());
        }
    }
    let crc = crc32(&bytes);
    bytes.extend_from_slice(&crc.to_be_bytes());
    static MANIFEST_TMP_COUNTER: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);
    let tmp_path = dir.join(format!(
        "retention.manifest.tmp-{}-{}",
        std::process::id(),
        MANIFEST_TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    {
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)
            .await?;
        file.write_all(&bytes).await?;
        file.sync_all().await?;
    }
    tokio::fs::rename(&tmp_path, dir.join(RETENTION_MANIFEST_FILE)).await?;
    sync_parent_dir(dir).await?;
    Ok(())
}

pub async fn reconcile_retention_manifest(dir: &Path) -> Result<RetentionManifest, StorageError> {
    let mut manifest = load_retention_manifest(dir).await?;
    if let Some(pending) = manifest.pending_delete {
        let segment = segment_path(dir, pending.base);
        if segment.exists() {
            manifest.pending_delete = None;
            persist_retention_manifest(dir, &manifest).await?;
        } else {
            manifest.retained_start = pending.target_start;
            manifest.pending_delete = None;
            persist_retention_manifest(dir, &manifest).await?;
        }
    }
    Ok(manifest)
}

pub const PARTITION_COUNT_FILE: &str = "partition-count.meta";
const PARTITION_COUNT_VERSION: u8 = 1;

pub async fn load_or_init_partition_count(
    root: &Path,
    lane_count: usize,
) -> Result<usize, StorageError> {
    if lane_count == 0 {
        return Err(StorageError::InvalidConfig("lane_count must be non-zero"));
    }
    tokio::fs::create_dir_all(root).await?;
    let path = root.join(PARTITION_COUNT_FILE);
    let requested = lane_count as u32;
    if path.exists() {
        let bytes = tokio::fs::read(&path).await?;
        if bytes.len() != 9 || bytes[0] != PARTITION_COUNT_VERSION {
            return Err(StorageError::Corruption {
                path,
                byte_offset: 0,
                reason: "partition count metadata invalid",
            });
        }
        let stored_crc = u32::from_be_bytes(bytes[5..9].try_into().unwrap());
        if crc32(&bytes[..5]) != stored_crc {
            return Err(StorageError::Corruption {
                path,
                byte_offset: 0,
                reason: "partition count metadata crc32 mismatch",
            });
        }
        let existing = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
        if existing != lane_count {
            return Err(StorageError::PartitionCountChanged {
                existing,
                requested: lane_count,
            });
        }
        return Ok(existing);
    }
    let mut bytes = Vec::with_capacity(9);
    bytes.push(PARTITION_COUNT_VERSION);
    bytes.extend_from_slice(&requested.to_be_bytes());
    let crc = crc32(&bytes);
    bytes.extend_from_slice(&crc.to_be_bytes());
    static COUNT_TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tmp_path = root.join(format!(
        "partition-count.meta.tmp-{}-{}",
        std::process::id(),
        COUNT_TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    ));
    {
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)
            .await?;
        file.write_all(&bytes).await?;
        file.sync_all().await?;
    }
    tokio::fs::rename(&tmp_path, &path).await?;
    sync_parent_dir(root).await?;
    Ok(lane_count)
}

pub async fn retained_start(
    root: &Path,
    partition: PartitionId,
) -> Result<LogOffset, StorageError> {
    let manifest = load_retention_manifest(&partition.path_in(root)).await?;
    Ok(manifest.retained_start)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredRecord {
    pub offset: LogOffset,
    pub producer_sequence: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogPosition {
    pub offset: LogOffset,
    pub segment_base: LogOffset,
    pub byte_offset: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SegmentInfo {
    pub base_offset: LogOffset,
    pub size_bytes: u64,
    pub record_count: u64,
    pub created_at: SystemTime,
    pub path: PathBuf,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RecoveryReport {
    pub records_recovered: u64,
    pub segments: usize,
    pub torn_tail_truncated_bytes: u64,
}

pub fn encode_record(sequence: u64, key: &[u8], value: &[u8]) -> Result<Vec<u8>, StorageError> {
    encode_record_with_limits(sequence, key, value, DEFAULT_MAX_RECORD_SIZE)
}

pub fn encode_record_with_limits(
    sequence: u64,
    key: &[u8],
    value: &[u8],
    max_record_size: usize,
) -> Result<Vec<u8>, StorageError> {
    if key.is_empty() {
        return Err(StorageError::EmptyKey);
    }
    let after_len = RECORD_FIXED_AFTER_LEN
        .checked_add(key.len())
        .and_then(|n| n.checked_add(value.len()))
        .ok_or(StorageError::RecordTooLarge {
            len: usize::MAX,
            max: max_record_size,
        })?;
    let total = RECORD_LEN_BYTES
        .checked_add(after_len)
        .ok_or(StorageError::RecordTooLarge {
            len: usize::MAX,
            max: max_record_size,
        })?;
    if total > max_record_size {
        return Err(StorageError::RecordTooLarge {
            len: total,
            max: max_record_size,
        });
    }
    if after_len > u32::MAX as usize {
        return Err(StorageError::RecordTooLarge {
            len: total,
            max: max_record_size,
        });
    }
    let mut crc_data = Vec::with_capacity(after_len - 4);
    crc_data.push(FORMAT_VERSION);
    crc_data.extend_from_slice(&sequence.to_be_bytes());
    crc_data.extend_from_slice(&(key.len() as u32).to_be_bytes());
    crc_data.extend_from_slice(&(value.len() as u32).to_be_bytes());
    crc_data.extend_from_slice(key);
    crc_data.extend_from_slice(value);
    let crc = crc32(&crc_data);
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(after_len as u32).to_be_bytes());
    out.extend_from_slice(&crc_data[..1]);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&crc_data[1..]);
    Ok(out)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FaultKind {
    Truncated,
    InvalidLength,
    RecordTooLarge,
    UnsupportedVersion(u8),
    InconsistentLengths,
    EmptyKey,
    CrcMismatch,
    NonMonotonicSequence,
}

impl FaultKind {
    fn reason(self) -> &'static str {
        match self {
            Self::Truncated => "truncated record",
            Self::InvalidLength => "invalid record length",
            Self::RecordTooLarge => "record exceeds maximum size",
            Self::UnsupportedVersion(_) => "unsupported record version",
            Self::InconsistentLengths => "record lengths inconsistent",
            Self::EmptyKey => "empty key",
            Self::CrcMismatch => "crc32 mismatch",
            Self::NonMonotonicSequence => "producer sequence not strictly increasing",
        }
    }
}

pub(crate) struct ScanFault {
    kind: FaultKind,
    byte_offset: u64,
    declared_total: Option<u64>,
}

struct ParsedRecord {
    producer_sequence: u64,
    key: Vec<u8>,
    value: Vec<u8>,
    total_len: u64,
}

struct Header {
    version: u8,
    crc: u32,
    producer_sequence: u64,
    key_len: usize,
    value_len: usize,
    declared_total: u64,
}

fn parse_header(buf: &[u8], max_record_size: usize) -> Result<Header, ScanFault> {
    let record_len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
    let declared_total = RECORD_LEN_BYTES as u64 + record_len as u64;
    let sane =
        (RECORD_FIXED_AFTER_LEN..=(max_record_size - RECORD_LEN_BYTES)).contains(&record_len);
    let declared = if sane { Some(declared_total) } else { None };
    let fault = |kind| ScanFault {
        kind,
        byte_offset: 0,
        declared_total: declared,
    };
    if record_len < RECORD_FIXED_AFTER_LEN {
        return Err(fault(FaultKind::InvalidLength));
    }
    if record_len > max_record_size - RECORD_LEN_BYTES {
        return Err(fault(FaultKind::RecordTooLarge));
    }
    let version = buf[4];
    if version != FORMAT_VERSION {
        return Err(fault(FaultKind::UnsupportedVersion(version)));
    }
    let crc = u32::from_be_bytes(buf[5..9].try_into().unwrap());
    let producer_sequence = u64::from_be_bytes(buf[9..17].try_into().unwrap());
    let key_len = u32::from_be_bytes(buf[17..21].try_into().unwrap()) as usize;
    let value_len = u32::from_be_bytes(buf[21..25].try_into().unwrap()) as usize;
    if key_len == 0 {
        return Err(fault(FaultKind::EmptyKey));
    }
    let expected = RECORD_FIXED_AFTER_LEN
        .checked_add(key_len)
        .and_then(|n| n.checked_add(value_len));
    if expected != Some(record_len) {
        return Err(fault(FaultKind::InconsistentLengths));
    }
    Ok(Header {
        version,
        crc,
        producer_sequence,
        key_len,
        value_len,
        declared_total,
    })
}

async fn fill_buf(file: &mut File, buf: &mut [u8]) -> Result<usize, StorageError> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]).await {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(filled)
}

enum ReadFault {
    Scan(ScanFault),
    Io(StorageError),
}

impl From<ScanFault> for ReadFault {
    fn from(fault: ScanFault) -> Self {
        Self::Scan(fault)
    }
}

async fn read_raw_record(
    file: &mut File,
    max_record_size: usize,
    last_sequence: &mut Option<u64>,
) -> Result<Option<ParsedRecord>, ReadFault> {
    let mut header_buf = [0u8; RECORD_HEADER_BYTES];
    let n = fill_buf(file, &mut header_buf)
        .await
        .map_err(ReadFault::Io)?;
    if n == 0 {
        return Ok(None);
    }
    if n < RECORD_HEADER_BYTES {
        return Err(ReadFault::Scan(ScanFault {
            kind: FaultKind::Truncated,
            byte_offset: 0,
            declared_total: None,
        }));
    }
    let header = parse_header(&header_buf, max_record_size)?;
    let body_len = header.key_len + header.value_len;
    let mut body = vec![0u8; body_len];
    let n = fill_buf(file, &mut body).await.map_err(ReadFault::Io)?;
    if n < body_len {
        return Err(ReadFault::Scan(ScanFault {
            kind: FaultKind::Truncated,
            byte_offset: 0,
            declared_total: Some(header.declared_total),
        }));
    }
    let mut crc_data = Vec::with_capacity(body_len + 16);
    crc_data.push(header.version);
    crc_data.extend_from_slice(&header.producer_sequence.to_be_bytes());
    crc_data.extend_from_slice(&(header.key_len as u32).to_be_bytes());
    crc_data.extend_from_slice(&(header.value_len as u32).to_be_bytes());
    crc_data.extend_from_slice(&body);
    if crc32(&crc_data) != header.crc {
        return Err(ReadFault::Scan(ScanFault {
            kind: FaultKind::CrcMismatch,
            byte_offset: 0,
            declared_total: Some(header.declared_total),
        }));
    }
    if let Some(prev) = *last_sequence {
        if header.producer_sequence <= prev {
            return Err(ReadFault::Scan(ScanFault {
                kind: FaultKind::NonMonotonicSequence,
                byte_offset: 0,
                declared_total: Some(header.declared_total),
            }));
        }
    }
    *last_sequence = Some(header.producer_sequence);
    let value = body.split_off(header.key_len);
    Ok(Some(ParsedRecord {
        producer_sequence: header.producer_sequence,
        key: body,
        value,
        total_len: header.declared_total,
    }))
}

pub(crate) struct SegmentScan {
    pub(crate) record_count: u64,
    pub(crate) valid_end: u64,
    pub(crate) fault: Option<ScanFault>,
}

pub(crate) async fn scan_segment(
    path: &Path,
    max_record_size: usize,
    last_sequence: &mut Option<u64>,
) -> Result<SegmentScan, StorageError> {
    let mut file = File::open(path).await?;
    let mut scan = SegmentScan {
        record_count: 0,
        valid_end: 0,
        fault: None,
    };
    loop {
        let result = read_raw_record(&mut file, max_record_size, last_sequence).await;
        match result {
            Ok(Some(record)) => {
                scan.record_count += 1;
                scan.valid_end = scan.valid_end.saturating_add(record.total_len);
            }
            Ok(None) => break,
            Err(ReadFault::Io(e)) => return Err(e),
            Err(ReadFault::Scan(mut fault)) => {
                fault.byte_offset = scan.valid_end;
                scan.fault = Some(fault);
                break;
            }
        }
    }
    Ok(scan)
}

pub const SEQUENCE_CHECKPOINT_FILE: &str = "sequence.checkpoint";
const CHECKPOINT_VERSION: u8 = 1;
const CHECKPOINT_ENTRY_BYTES: usize = 4 + 1 + 4 + 8;

fn encode_checkpoint_entry(sequence: u64) -> Vec<u8> {
    let mut crc_data = Vec::with_capacity(1 + 8);
    crc_data.push(CHECKPOINT_VERSION);
    crc_data.extend_from_slice(&sequence.to_be_bytes());
    let crc = crc32(&crc_data);
    let mut out = Vec::with_capacity(CHECKPOINT_ENTRY_BYTES);
    out.extend_from_slice(&13u32.to_be_bytes());
    out.push(CHECKPOINT_VERSION);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&sequence.to_be_bytes());
    out
}

pub async fn load_sequence_checkpoint(dir: &Path) -> Result<Option<u64>, StorageError> {
    let path = dir.join(SEQUENCE_CHECKPOINT_FILE);
    let bytes = match tokio::fs::read(&path).await {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut max_sequence: Option<u64> = None;
    let mut pos = 0usize;
    let mut torn: Option<usize> = None;
    while pos < bytes.len() {
        if bytes.len() - pos < CHECKPOINT_ENTRY_BYTES {
            torn = Some(pos);
            break;
        }
        let is_final = pos + CHECKPOINT_ENTRY_BYTES >= bytes.len();
        let entry_len = u32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        let version = bytes[pos + 4];
        let stored_crc = u32::from_be_bytes(bytes[pos + 5..pos + 9].try_into().unwrap());
        let sequence = u64::from_be_bytes(bytes[pos + 9..pos + 17].try_into().unwrap());
        let mut crc_data = Vec::with_capacity(9);
        crc_data.push(version);
        crc_data.extend_from_slice(&sequence.to_be_bytes());
        if entry_len != 13 || version != CHECKPOINT_VERSION || crc32(&crc_data) != stored_crc {
            if is_final {
                torn = Some(pos);
                break;
            }
            return Err(StorageError::Corruption {
                path: path.clone(),
                byte_offset: pos as u64,
                reason: "sequence checkpoint journal corrupt",
            });
        }
        max_sequence = Some(max_sequence.map_or(sequence, |current| current.max(sequence)));
        pos += CHECKPOINT_ENTRY_BYTES;
    }
    if let Some(valid_end) = torn {
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .await?;
        file.set_len(valid_end as u64).await?;
        file.sync_all().await?;
    }
    Ok(max_sequence)
}

pub async fn sequence_checkpoint_floor(
    root: &Path,
    partition: PartitionId,
) -> Result<Option<u64>, StorageError> {
    load_sequence_checkpoint(&partition.path_in(root)).await
}

pub async fn recover_next_sequence(
    root: &Path,
    lane_count: usize,
    config: SegmentConfig,
) -> Result<u64, StorageError> {
    let mut max_sequence: Option<u64> = None;
    for lane in 0..lane_count {
        let partition = PartitionId(lane as u32);
        reconcile_retention_manifest(&partition.path_in(root)).await?;
        if let Some(floor) = sequence_checkpoint_floor(root, partition).await? {
            max_sequence = Some(max_sequence.map_or(floor, |current| current.max(floor)));
        }
        let start = retained_start(root, partition).await?;
        let mut reader = LogReader::open(root, partition, config, start).await?;
        while let Some(record) = reader.next_record().await? {
            max_sequence = Some(max_sequence.map_or(record.producer_sequence, |current| {
                current.max(record.producer_sequence)
            }));
        }
    }
    match max_sequence {
        None => Ok(0),
        Some(max) => max.checked_add(1).ok_or(StorageError::SequenceExhausted),
    }
}

fn fault_to_error(path: &Path, fault: &ScanFault) -> StorageError {
    match fault.kind {
        FaultKind::UnsupportedVersion(found) => StorageError::UnsupportedVersion {
            path: path.to_path_buf(),
            byte_offset: fault.byte_offset,
            found,
        },
        kind => StorageError::Corruption {
            path: path.to_path_buf(),
            byte_offset: fault.byte_offset,
            reason: kind.reason(),
        },
    }
}

fn is_torn_tail(fault: &ScanFault, file_len: u64) -> bool {
    if fault.kind == FaultKind::Truncated {
        return true;
    }
    match fault.declared_total {
        Some(total) => fault.byte_offset.saturating_add(total) >= file_len,
        None => false,
    }
}

pub(crate) async fn list_segment_files(
    dir: &Path,
) -> Result<Vec<(LogOffset, PathBuf)>, StorageError> {
    let mut out = Vec::new();
    let mut entries = match tokio::fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e.into()),
    };
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(stem) = name.strip_suffix(".seg") else {
            continue;
        };
        let parsed = stem.parse::<u64>().ok().filter(|_| stem.len() == 20);
        match parsed {
            Some(base) => out.push((LogOffset(base), path)),
            None => {
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: 0,
                    reason: "segment filename does not match {base:020}.seg",
                })
            }
        }
    }
    out.sort_by_key(|(base, _)| *base);
    Ok(out)
}

pub(crate) fn segment_path(dir: &Path, base: LogOffset) -> PathBuf {
    dir.join(format!("{:020}.seg", base.0))
}

pub(crate) async fn created_at(path: &Path) -> SystemTime {
    match tokio::fs::metadata(path).await {
        Ok(meta) => meta
            .created()
            .or_else(|_| meta.modified())
            .unwrap_or(SystemTime::UNIX_EPOCH),
        Err(_) => SystemTime::UNIX_EPOCH,
    }
}

pub struct SegmentedLog {
    dir: PathBuf,
    partition: PartitionId,
    config: SegmentConfig,
    segments: Vec<SegmentInfo>,
    active: Option<File>,
    end_offset: LogOffset,
    start_offset: LogOffset,
    last_sequence: Option<u64>,
    recovery: RecoveryReport,
    seq_checkpoint_file: Option<File>,
    checkpoint_max: Option<u64>,
    fail_next_append: bool,
    fail_next_partial_append: bool,
    fail_next_sync: bool,
}

fn max_sequence(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
}

impl SegmentedLog {
    pub async fn open(
        root: &Path,
        partition: PartitionId,
        config: SegmentConfig,
    ) -> Result<Self, StorageError> {
        config.validate()?;
        let dir = partition.path_in(root);
        tokio::fs::create_dir_all(&dir).await?;
        let manifest = reconcile_retention_manifest(&dir).await?;
        let start_offset = manifest.retained_start;
        let checkpoint_max = load_sequence_checkpoint(&dir).await?;
        let checkpoint_path = dir.join(SEQUENCE_CHECKPOINT_FILE);
        if !checkpoint_path.exists() {
            let created = File::create(&checkpoint_path).await?;
            created.sync_all().await?;
            drop(created);
            sync_parent_dir(&dir).await?;
        }
        let seq_checkpoint_file = Some(
            tokio::fs::OpenOptions::new()
                .append(true)
                .open(&checkpoint_path)
                .await?,
        );
        let files = list_segment_files(&dir).await?;
        let mut segments: Vec<SegmentInfo> = Vec::new();
        let mut end_offset = start_offset;
        let mut last_sequence: Option<u64> = None;
        let mut report = RecoveryReport::default();
        if files.is_empty() {
            let path = segment_path(&dir, start_offset);
            File::create(&path).await?;
            segments.push(SegmentInfo {
                base_offset: start_offset,
                size_bytes: 0,
                record_count: 0,
                created_at: created_at(&path).await,
                path,
            });
        } else {
            let file_count = files.len();
            for (idx, (base, path)) in files.into_iter().enumerate() {
                let is_last = idx + 1 == file_count;
                if base != end_offset {
                    return Err(StorageError::Corruption {
                        path: path.clone(),
                        byte_offset: 0,
                        reason: "segment base offset does not match preceding record count",
                    });
                }
                let file_len = tokio::fs::metadata(&path).await?.len();
                let scan = scan_segment(&path, config.max_record_size, &mut last_sequence).await?;
                let mut size_bytes = scan.valid_end;
                if let Some(fault) = &scan.fault {
                    if is_last && is_torn_tail(fault, file_len) {
                        let truncated = file_len - scan.valid_end;
                        tokio::fs::OpenOptions::new()
                            .write(true)
                            .open(&path)
                            .await?
                            .set_len(scan.valid_end)
                            .await?;
                        report.torn_tail_truncated_bytes += truncated;
                    } else {
                        return Err(fault_to_error(&path, fault));
                    }
                } else {
                    size_bytes = file_len;
                }
                end_offset = LogOffset(end_offset.0 + scan.record_count);
                report.records_recovered += scan.record_count;
                segments.push(SegmentInfo {
                    base_offset: base,
                    size_bytes,
                    record_count: scan.record_count,
                    created_at: created_at(&path).await,
                    path,
                });
            }
        }
        report.segments = segments.len();
        let last_sequence = max_sequence(last_sequence, checkpoint_max);
        let active_path = segments.last().unwrap().path.clone();
        let active = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&active_path)
            .await?;
        Ok(Self {
            dir,
            partition,
            config,
            segments,
            active: Some(active),
            end_offset,
            start_offset,
            last_sequence,
            recovery: report,
            seq_checkpoint_file,
            checkpoint_max,
            fail_next_append: false,
            fail_next_partial_append: false,
            fail_next_sync: false,
        })
    }

    pub fn partition(&self) -> PartitionId {
        self.partition
    }

    pub fn end_offset(&self) -> LogOffset {
        self.end_offset
    }

    pub fn start_offset(&self) -> LogOffset {
        self.start_offset
    }

    pub fn segments(&self) -> &[SegmentInfo] {
        &self.segments
    }

    pub fn recovery(&self) -> RecoveryReport {
        self.recovery
    }

    #[doc(hidden)]
    pub fn fail_next_append(&mut self) {
        self.fail_next_append = true;
    }

    #[doc(hidden)]
    pub fn fail_next_partial_append(&mut self) {
        self.fail_next_partial_append = true;
    }

    #[doc(hidden)]
    pub fn fail_next_sync(&mut self) {
        self.fail_next_sync = true;
    }

    async fn rotate(&mut self) -> Result<(), StorageError> {
        if let Some(mut file) = self.active.take() {
            file.flush().await?;
        }
        let base = self.end_offset;
        let path = segment_path(&self.dir, base);
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await?;
        self.segments.push(SegmentInfo {
            base_offset: base,
            size_bytes: 0,
            record_count: 0,
            created_at: SystemTime::now(),
            path,
        });
        self.active = Some(file);
        Ok(())
    }

    fn active_expired(&self) -> bool {
        let Some(max_age) = self.config.max_segment_age else {
            return false;
        };
        let Some(active) = self.segments.last() else {
            return false;
        };
        if active.record_count == 0 {
            return false;
        }
        active
            .created_at
            .elapsed()
            .map(|age| age >= max_age)
            .unwrap_or(false)
    }

    pub async fn sync_active(&mut self) -> Result<(), StorageError> {
        if let Some(sequence) = self.last_sequence {
            let needs_checkpoint = match self.checkpoint_max {
                Some(max) => sequence > max,
                None => true,
            };
            if needs_checkpoint {
                let entry = encode_checkpoint_entry(sequence);
                if let Some(file) = self.seq_checkpoint_file.as_mut() {
                    file.write_all(&entry).await?;
                    file.sync_all().await?;
                }
                self.checkpoint_max = Some(sequence);
            }
        }
        if self.fail_next_sync {
            self.fail_next_sync = false;
            return Err(StorageError::Io(io::Error::other("injected sync failure")));
        }
        if let Some(file) = self.active.as_mut() {
            file.flush().await?;
            file.sync_all().await?;
        }
        Ok(())
    }

    pub async fn truncate_to(&mut self, end: LogOffset) -> Result<(), StorageError> {
        if end < self.start_offset || end > self.end_offset {
            return Err(StorageError::OffsetOutOfRange {
                offset: end,
                start: self.start_offset,
                end: self.end_offset,
            });
        }
        if end == self.end_offset {
            return Ok(());
        }
        let mut target_segment = 0usize;
        let mut target_byte: u64 = 0;
        let mut kept_sequence: Option<u64> = None;
        let mut remaining = end.0 - self.start_offset.0;
        let mut found = false;
        for (idx, segment) in self.segments.iter().enumerate() {
            if remaining == 0 {
                target_segment = idx;
                target_byte = 0;
                found = true;
                break;
            }
            if remaining < segment.record_count {
                let path = segment.path.clone();
                let mut file = File::open(&path).await?;
                let mut last_sequence: Option<u64> = None;
                let mut byte_pos: u64 = 0;
                for _ in 0..remaining {
                    match read_raw_record(
                        &mut file,
                        self.config.max_record_size,
                        &mut last_sequence,
                    )
                    .await
                    {
                        Ok(Some(record)) => {
                            byte_pos = byte_pos.saturating_add(record.total_len);
                        }
                        Ok(None) => {
                            return Err(StorageError::Corruption {
                                path,
                                byte_offset: byte_pos,
                                reason: "segment ended before committed end",
                            })
                        }
                        Err(ReadFault::Io(e)) => return Err(e),
                        Err(ReadFault::Scan(fault)) => return Err(fault_to_error(&path, &fault)),
                    }
                }
                kept_sequence = last_sequence;
                target_segment = idx;
                target_byte = byte_pos;
                found = true;
                break;
            }
            remaining -= segment.record_count;
            if remaining == 0 {
                let path = segment.path.clone();
                let mut file = File::open(&path).await?;
                let mut last_sequence: Option<u64> = None;
                let mut byte_pos: u64 = 0;
                loop {
                    match read_raw_record(
                        &mut file,
                        self.config.max_record_size,
                        &mut last_sequence,
                    )
                    .await
                    {
                        Ok(Some(record)) => byte_pos = byte_pos.saturating_add(record.total_len),
                        Ok(None) => break,
                        Err(ReadFault::Io(e)) => return Err(e),
                        Err(ReadFault::Scan(fault)) => return Err(fault_to_error(&path, &fault)),
                    }
                }
                kept_sequence = last_sequence;
                target_segment = idx;
                target_byte = byte_pos;
                found = true;
                break;
            }
        }
        if !found {
            return Err(StorageError::OffsetOutOfRange {
                offset: end,
                start: self.start_offset,
                end: self.end_offset,
            });
        }
        while self.segments.len() > target_segment + 1 {
            let removed = self.segments.pop().unwrap();
            self.active = None;
            tokio::fs::remove_file(&removed.path).await?;
        }
        {
            self.active = None;
            let path = self.segments[target_segment].path.clone();
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .await?;
            file.set_len(target_byte).await?;
            file.sync_all().await?;
            self.segments[target_segment].size_bytes = target_byte;
            self.segments[target_segment].record_count =
                end.0 - self.segments[target_segment].base_offset.0;
            self.active = Some(
                tokio::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .await?,
            );
        }
        self.end_offset = end;
        self.last_sequence = max_sequence(kept_sequence, self.checkpoint_max);
        Ok(())
    }

    pub async fn append(
        &mut self,
        producer_sequence: u64,
        key: &[u8],
        value: &[u8],
    ) -> Result<LogPosition, StorageError> {
        if let Some(prev) = self.last_sequence {
            if producer_sequence <= prev {
                return Err(StorageError::Corruption {
                    path: self.dir.clone(),
                    byte_offset: self.segments.last().map(|s| s.size_bytes).unwrap_or(0),
                    reason: "producer sequence not strictly increasing within partition",
                });
            }
        }
        let encoded =
            encode_record_with_limits(producer_sequence, key, value, self.config.max_record_size)?;
        let (active_size, active_count) = {
            let active = self.segments.last().unwrap();
            (active.size_bytes, active.record_count)
        };
        let would_exceed = active_count > 0
            && active_size.saturating_add(encoded.len() as u64) > self.config.max_segment_size;
        if would_exceed || self.active_expired() {
            self.rotate().await?;
        }
        let (segment_base, byte_offset) = {
            let active = self.segments.last().unwrap();
            (active.base_offset, active.size_bytes)
        };
        if self.fail_next_append {
            self.fail_next_append = false;
            return Err(StorageError::Io(io::Error::other(
                "injected append failure",
            )));
        }
        if self.fail_next_partial_append {
            self.fail_next_partial_append = false;
            let half = encoded.len() / 2;
            if let Some(file) = self.active.as_mut() {
                let _ = file.write_all(&encoded[..half]).await;
            }
            return Err(StorageError::Io(io::Error::other(
                "injected partial append failure",
            )));
        }
        let file = self.active.as_mut().unwrap();
        file.write_all(&encoded).await?;
        let active = self.segments.last_mut().unwrap();
        active.size_bytes = active.size_bytes.saturating_add(encoded.len() as u64);
        active.record_count += 1;
        self.last_sequence = Some(producer_sequence);
        let offset = self.end_offset;
        self.end_offset = self.end_offset.inc();
        Ok(LogPosition {
            offset,
            segment_base,
            byte_offset,
        })
    }
}

pub struct LogReader {
    dir: PathBuf,
    segments: Vec<SegmentInfo>,
    segment_idx: usize,
    file: Option<File>,
    byte_pos: u64,
    next_offset: LogOffset,
    records_left_in_segment: Option<u64>,
    last_sequence: Option<u64>,
    max_record_size: usize,
}

impl LogReader {
    pub async fn open(
        root: &Path,
        partition: PartitionId,
        config: SegmentConfig,
        from: LogOffset,
    ) -> Result<Self, StorageError> {
        config.validate()?;
        let dir = partition.path_in(root);
        let manifest = load_retention_manifest(&dir).await?;
        if manifest.pending_delete.is_some() {
            return Err(StorageError::Corruption {
                path: dir.join(RETENTION_MANIFEST_FILE),
                byte_offset: 0,
                reason: "retention deletion in progress; run recovery before reading",
            });
        }
        let retained = manifest.retained_start;
        let files = list_segment_files(&dir).await?;
        let mut segments: Vec<SegmentInfo> = Vec::new();
        let mut cumulative = retained;
        let mut last_sequence: Option<u64> = None;
        let file_count = files.len();
        for (idx, (base, path)) in files.into_iter().enumerate() {
            if base != cumulative {
                return Err(StorageError::Corruption {
                    path: path.clone(),
                    byte_offset: 0,
                    reason: "segment base offset does not match preceding record count",
                });
            }
            let scan = scan_segment(&path, config.max_record_size, &mut last_sequence).await?;
            if let Some(fault) = &scan.fault {
                if idx + 1 != file_count {
                    return Err(fault_to_error(&path, fault));
                }
            }
            let size_bytes = tokio::fs::metadata(&path).await?.len();
            cumulative = LogOffset(cumulative.0 + scan.record_count);
            segments.push(SegmentInfo {
                base_offset: base,
                size_bytes,
                record_count: scan.record_count,
                created_at: created_at(&path).await,
                path,
            });
        }
        if from < retained || from > cumulative {
            return Err(StorageError::OffsetOutOfRange {
                offset: from,
                start: retained,
                end: cumulative,
            });
        }
        let segment_idx = segments
            .iter()
            .rposition(|s| s.base_offset <= from)
            .unwrap_or(0);
        let mut reader = Self {
            dir,
            segments,
            segment_idx,
            file: None,
            byte_pos: 0,
            next_offset: LogOffset::ZERO,
            records_left_in_segment: None,
            last_sequence: None,
            max_record_size: config.max_record_size,
        };
        if reader.segments.is_empty() {
            reader.next_offset = cumulative;
            return Ok(reader);
        }
        reader.open_segment(segment_idx).await?;
        reader.next_offset = reader.segments[segment_idx].base_offset;
        let mut skip_seq: Option<u64> = None;
        while reader.next_offset < from {
            let file = reader.file.as_mut().unwrap();
            match read_raw_record(file, reader.max_record_size, &mut skip_seq).await {
                Ok(Some(record)) => {
                    reader.byte_pos = reader.byte_pos.saturating_add(record.total_len);
                    reader.next_offset = reader.next_offset.inc();
                    if let Some(left) = &mut reader.records_left_in_segment {
                        *left = left.saturating_sub(1);
                    }
                }
                Ok(None) => {
                    return Err(StorageError::OffsetOutOfRange {
                        offset: from,
                        start: retained,
                        end: reader.next_offset,
                    });
                }
                Err(ReadFault::Io(e)) => return Err(e),
                Err(ReadFault::Scan(_)) => {
                    return Err(StorageError::OffsetOutOfRange {
                        offset: from,
                        start: retained,
                        end: reader.next_offset,
                    });
                }
            }
        }
        reader.last_sequence = skip_seq;
        Ok(reader)
    }

    async fn open_segment(&mut self, idx: usize) -> Result<(), StorageError> {
        let info = &self.segments[idx];
        self.file = Some(File::open(&info.path).await?);
        self.byte_pos = 0;
        self.records_left_in_segment = Some(info.record_count);
        Ok(())
    }

    async fn advance_segment(&mut self) -> Result<bool, StorageError> {
        if self.segment_idx + 1 < self.segments.len() {
            self.segment_idx += 1;
            if self.segments[self.segment_idx].base_offset != self.next_offset {
                return Err(StorageError::Corruption {
                    path: self.segments[self.segment_idx].path.clone(),
                    byte_offset: 0,
                    reason: "segment base offset does not match reader position",
                });
            }
            self.open_segment(self.segment_idx).await?;
            return Ok(true);
        }
        let files = list_segment_files(&self.dir).await?;
        let current_base = self.segments.get(self.segment_idx).map(|s| s.base_offset);
        let next_file = files
            .iter()
            .find(|(base, _)| Some(*base) > current_base)
            .cloned();
        let Some((base, path)) = next_file else {
            return Ok(false);
        };
        if base != self.next_offset {
            return Err(StorageError::Corruption {
                path,
                byte_offset: 0,
                reason: "segment base offset does not match reader position",
            });
        }
        self.segments.push(SegmentInfo {
            base_offset: base,
            size_bytes: 0,
            record_count: 0,
            created_at: created_at(&path).await,
            path: path.clone(),
        });
        self.segment_idx = self.segments.len() - 1;
        self.file = Some(File::open(&path).await?);
        self.byte_pos = 0;
        self.records_left_in_segment = None;
        Ok(true)
    }

    pub fn next_offset(&self) -> LogOffset {
        self.next_offset
    }

    pub async fn next_record(&mut self) -> Result<Option<StoredRecord>, StorageError> {
        if self.segments.is_empty() {
            let files = list_segment_files(&self.dir).await?;
            if let Some((base, path)) = files.into_iter().next() {
                if base != self.next_offset {
                    return Err(StorageError::Corruption {
                        path,
                        byte_offset: 0,
                        reason: "first segment base offset does not match reader position",
                    });
                }
                self.segments.push(SegmentInfo {
                    base_offset: base,
                    size_bytes: 0,
                    record_count: 0,
                    created_at: created_at(&path).await,
                    path: path.clone(),
                });
                self.segment_idx = 0;
                self.file = Some(File::open(&path).await?);
                self.byte_pos = 0;
                self.records_left_in_segment = None;
            } else {
                return Ok(None);
            }
        }
        loop {
            if self.file.is_none() {
                self.open_segment(self.segment_idx).await?;
            }
            if self.records_left_in_segment == Some(0) {
                if self.advance_segment().await? {
                    continue;
                }
                self.records_left_in_segment = None;
            }
            let start = self.byte_pos;
            let result = {
                let file = self.file.as_mut().unwrap();
                read_raw_record(file, self.max_record_size, &mut self.last_sequence).await
            };
            match result {
                Ok(Some(record)) => {
                    self.byte_pos = self.byte_pos.saturating_add(record.total_len);
                    if let Some(left) = &mut self.records_left_in_segment {
                        *left = left.saturating_sub(1);
                    }
                    let offset = self.next_offset;
                    self.next_offset = self.next_offset.inc();
                    return Ok(Some(StoredRecord {
                        offset,
                        producer_sequence: record.producer_sequence,
                        key: record.key,
                        value: record.value,
                    }));
                }
                Ok(None) => {
                    if self.advance_segment().await? {
                        continue;
                    }
                    if let Some(file) = self.file.as_mut() {
                        file.seek(SeekFrom::Start(start)).await?;
                    }
                    return Ok(None);
                }
                Err(ReadFault::Io(e)) => return Err(e),
                Err(ReadFault::Scan(mut fault)) => {
                    fault.byte_offset = start;
                    if fault.kind == FaultKind::Truncated {
                        let file = self.file.as_mut().unwrap();
                        file.seek(SeekFrom::Start(start)).await?;
                        return Ok(None);
                    }
                    let path = self.segments[self.segment_idx].path.clone();
                    return Err(fault_to_error(&path, &fault));
                }
            }
        }
    }
}
