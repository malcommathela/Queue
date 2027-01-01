use crate::storage::{
    created_at, list_segment_files, persist_retention_manifest, reconcile_retention_manifest,
    scan_segment, sync_parent_dir, LogOffset, PartitionId, PendingDelete, SegmentConfig,
    StorageError,
};
use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RetentionPolicy {
    pub max_bytes_per_partition: Option<u64>,
    pub max_age: Option<Duration>,
    pub max_sealed_segments: Option<usize>,
    pub group_expiry: Option<Duration>,
}

impl RetentionPolicy {
    pub fn enabled(&self) -> bool {
        self.max_bytes_per_partition.is_some()
            || self.max_age.is_some()
            || self.max_sealed_segments.is_some()
    }

    pub fn validate(&self) -> Result<(), StorageError> {
        if matches!(self.max_age, Some(age) if age.is_zero()) {
            return Err(StorageError::InvalidConfig(
                "retention max_age must be non-zero when set",
            ));
        }
        if matches!(self.group_expiry, Some(age) if age.is_zero()) {
            return Err(StorageError::InvalidConfig(
                "retention group_expiry must be non-zero when set",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct ConsumerPinInput {
    pub group: String,
    pub committed: LogOffset,
    pub reliable: bool,
    pub session_active: bool,
    pub last_activity_ms: u64,
}

pub fn applicable_min_pin(
    pins: &[ConsumerPinInput],
    policy: &RetentionPolicy,
    now_ms: u64,
) -> Option<LogOffset> {
    let expiry_ms = policy.group_expiry.map(|d| d.as_millis() as u64);
    let mut min: Option<LogOffset> = None;
    for pin in pins {
        if pin.reliable && !pin.session_active {
            if let Some(expiry) = expiry_ms {
                if now_ms.saturating_sub(pin.last_activity_ms) > expiry {
                    continue;
                }
            }
        }
        min = Some(match min {
            None => pin.committed,
            Some(current) => current.min(pin.committed),
        });
    }
    min
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RetentionFaults {
    pub fail_delete: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RetentionReport {
    pub segments_deleted: u64,
    pub bytes_reclaimed: u64,
    pub blocked_by_consumer: u64,
    pub blocked_by_durability: u64,
    pub blocked_by_policy: u64,
    pub retained_start: LogOffset,
    pub retained_bytes: u64,
    pub total_bytes: u64,
    pub retained_segments: u64,
    pub visible_end: LogOffset,
}

struct SegmentEntry {
    base: LogOffset,
    end: LogOffset,
    size_bytes: u64,
    created_at: SystemTime,
    path: std::path::PathBuf,
}

#[allow(clippy::too_many_arguments)]
pub async fn enforce_retention(
    root: &Path,
    partition: PartitionId,
    segment_config: SegmentConfig,
    policy: &RetentionPolicy,
    visible_end: LogOffset,
    pins: &[ConsumerPinInput],
    now: SystemTime,
    now_ms: u64,
    faults: RetentionFaults,
) -> Result<RetentionReport, StorageError> {
    policy.validate()?;
    segment_config.validate()?;
    let dir = partition.path_in(root);
    if !dir.exists() {
        return Ok(RetentionReport {
            visible_end,
            ..RetentionReport::default()
        });
    }
    let mut manifest = reconcile_retention_manifest(&dir).await?;
    let files = list_segment_files(&dir).await?;
    let mut report = RetentionReport {
        retained_start: manifest.retained_start,
        visible_end,
        ..RetentionReport::default()
    };
    if files.is_empty() {
        return Ok(report);
    }
    let file_count = files.len();
    let mut segments: Vec<SegmentEntry> = Vec::with_capacity(file_count);
    let mut cumulative = manifest.retained_start;
    let mut last_sequence: Option<u64> = None;
    for (idx, (base, path)) in files.into_iter().enumerate() {
        if base != cumulative {
            return Err(StorageError::Corruption {
                path: path.clone(),
                byte_offset: 0,
                reason: "segment base offset does not match retained start",
            });
        }
        let scan = scan_segment(&path, segment_config.max_record_size, &mut last_sequence).await?;
        let is_last = idx + 1 == file_count;
        if scan.fault.is_some() && !is_last {
            return Err(StorageError::Corruption {
                path: path.clone(),
                byte_offset: 0,
                reason: "sealed segment failed retention scan",
            });
        }
        let size_bytes = tokio::fs::metadata(&path).await?.len();
        let end = LogOffset(base.0 + scan.record_count);
        segments.push(SegmentEntry {
            base,
            end,
            size_bytes,
            created_at: created_at(&path).await,
            path,
        });
        cumulative = end;
    }
    let total_bytes: u64 = segments.iter().map(|s| s.size_bytes).sum();
    report.total_bytes = total_bytes;
    let mut current_bytes = total_bytes;
    if !policy.enabled() {
        report.retained_bytes = current_bytes;
        report.retained_segments = segments.len() as u64;
        report.blocked_by_policy = segments.len().saturating_sub(1) as u64;
        return Ok(report);
    }
    let pin_min = applicable_min_pin(pins, policy, now_ms);
    let sealed_total = segments.len().saturating_sub(1);
    let mut sealed_remaining = sealed_total;
    let mut idx = 0usize;
    while idx < sealed_total {
        let segment = &segments[idx];
        let bytes_exceeded = policy
            .max_bytes_per_partition
            .map(|max| current_bytes > max)
            .unwrap_or(false);
        let age_exceeded = policy.max_age.is_some_and(|max_age| {
            segment
                .created_at
                .checked_add(max_age)
                .map(|deadline| deadline <= now)
                .unwrap_or(false)
        });
        let count_exceeded = policy
            .max_sealed_segments
            .map(|max| sealed_remaining > max)
            .unwrap_or(false);
        if !bytes_exceeded && !age_exceeded && !count_exceeded {
            report.blocked_by_policy += (sealed_total - idx) as u64;
            break;
        }
        if segment.end > visible_end {
            report.blocked_by_durability += 1;
            break;
        }
        if let Some(pin) = pin_min {
            if segment.end > pin {
                report.blocked_by_consumer += 1;
                break;
            }
        }
        let (base, end, size_bytes, path) = (
            segment.base,
            segment.end,
            segment.size_bytes,
            segment.path.clone(),
        );
        manifest.pending_delete = Some(PendingDelete {
            base,
            target_start: end,
        });
        persist_retention_manifest(&dir, &manifest).await?;
        let delete_result: Result<(), StorageError> = if faults.fail_delete {
            Err(StorageError::Io(io::Error::other(
                "injected segment deletion failure",
            )))
        } else {
            match tokio::fs::remove_file(&path).await {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e.into()),
            }
        };
        if let Err(error) = delete_result {
            manifest.pending_delete = None;
            let _ = persist_retention_manifest(&dir, &manifest).await;
            return Err(error);
        }
        sync_parent_dir(&dir).await?;
        manifest.retained_start = end;
        manifest.pending_delete = None;
        persist_retention_manifest(&dir, &manifest).await?;
        current_bytes = current_bytes.saturating_sub(size_bytes);
        sealed_remaining -= 1;
        report.segments_deleted += 1;
        report.bytes_reclaimed += size_bytes;
        report.retained_start = end;
        idx += 1;
    }
    report.retained_bytes = current_bytes;
    report.retained_segments = (segments.len() as u64).saturating_sub(report.segments_deleted);
    Ok(report)
}
