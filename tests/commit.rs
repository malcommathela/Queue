use chronos_mq::commit::{encode_entry, CommitJournal, JournalEntry, ENTRY_BYTES};
use chronos_mq::storage::{LogOffset, PartitionId, StorageError};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::AsyncWriteExt;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root =
        std::env::temp_dir().join(format!("chronos-commit-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn entry(sequence: u64, partition: u32, offset: u64) -> JournalEntry {
    JournalEntry {
        sequence,
        partition: PartitionId(partition),
        offset: LogOffset(offset),
        visible_end: LogOffset(offset + 1),
        producer: None,
    }
}

#[tokio::test]
async fn journal_roundtrip_and_recovery() {
    let root = temp_root("roundtrip");
    {
        let mut journal = CommitJournal::open(&root).await.unwrap();
        journal
            .append_batch(&[entry(0, 1, 0), entry(1, 0, 0), entry(2, 1, 1)])
            .await
            .unwrap();
        assert_eq!(journal.watermark(), Some(2));
        assert_eq!(journal.visible_end(PartitionId(1)), LogOffset(2));
        assert_eq!(journal.visible_end(PartitionId(0)), LogOffset(1));
        assert_eq!(journal.visible_end(PartitionId(9)), LogOffset::ZERO);
    }
    let journal = CommitJournal::open(&root).await.unwrap();
    assert_eq!(journal.watermark(), Some(2));
    assert_eq!(journal.entry_count(), 3);
    assert_eq!(journal.recovery().entries_recovered, 3);
    assert_eq!(journal.recovery().torn_tail_truncated_bytes, 0);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn non_contiguous_batch_rejected() {
    let root = temp_root("noncontiguous");
    let mut journal = CommitJournal::open(&root).await.unwrap();
    let err = journal
        .append_batch(&[entry(0, 0, 0), entry(2, 0, 1)])
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::Corruption { .. }));
    assert_eq!(
        journal.watermark(),
        None,
        "rejected batch must not be written"
    );
    let reopened = CommitJournal::open(&root).await.unwrap();
    assert_eq!(reopened.entry_count(), 0);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn torn_partial_entry_truncated_on_recovery() {
    let root = temp_root("torn-partial");
    {
        let mut journal = CommitJournal::open(&root).await.unwrap();
        journal.append_batch(&[entry(0, 0, 0)]).await.unwrap();
    }
    let path = root.join("commit.journal");
    {
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .await
            .unwrap();
        file.write_all(&encode_entry(&entry(1, 0, 1))[..13])
            .await
            .unwrap();
    }
    let journal = CommitJournal::open(&root).await.unwrap();
    assert_eq!(journal.watermark(), Some(0));
    assert_eq!(journal.recovery().torn_tail_truncated_bytes, 13);
    assert_eq!(
        tokio::fs::metadata(&path).await.unwrap().len(),
        ENTRY_BYTES as u64
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn corrupt_final_entry_truncated_but_middle_entry_fails_hard() {
    let root = temp_root("corrupt-final");
    {
        let mut journal = CommitJournal::open(&root).await.unwrap();
        journal
            .append_batch(&[entry(0, 0, 0), entry(1, 0, 1)])
            .await
            .unwrap();
    }
    let path = root.join("commit.journal");
    {
        let mut bytes = tokio::fs::read(&path).await.unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        tokio::fs::write(&path, &bytes).await.unwrap();
    }
    let journal = CommitJournal::open(&root).await.unwrap();
    assert_eq!(
        journal.watermark(),
        Some(0),
        "corrupt final entry must be excluded"
    );
    drop(journal);
    {
        let mut journal = CommitJournal::open(&root).await.unwrap();
        journal.append_batch(&[entry(1, 0, 1)]).await.unwrap();
    }
    {
        let mut bytes = tokio::fs::read(&path).await.unwrap();
        bytes[36] ^= 0xFF;
        tokio::fs::write(&path, &bytes).await.unwrap();
    }
    let err = match CommitJournal::open(&root).await {
        Ok(_) => panic!("expected corruption error"),
        Err(e) => e,
    };
    assert!(
        matches!(err, StorageError::Corruption { .. }),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn sequence_gap_in_journal_fails_recovery() {
    let root = temp_root("gap");
    let mut bytes = encode_entry(&entry(0, 0, 0));
    bytes.extend_from_slice(&encode_entry(&entry(2, 0, 1)));
    tokio::fs::write(root.join("commit.journal"), &bytes)
        .await
        .unwrap();
    let err = match CommitJournal::open(&root).await {
        Ok(_) => panic!("expected corruption error"),
        Err(e) => e,
    };
    assert!(
        matches!(err, StorageError::Corruption { .. }),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn offset_gap_in_journal_fails_recovery() {
    let root = temp_root("offset-gap");
    let mut bytes = encode_entry(&entry(0, 0, 0));
    bytes.extend_from_slice(&encode_entry(&entry(1, 0, 5)));
    tokio::fs::write(root.join("commit.journal"), &bytes)
        .await
        .unwrap();
    let err = match CommitJournal::open(&root).await {
        Ok(_) => panic!("expected corruption error"),
        Err(e) => e,
    };
    assert!(
        matches!(err, StorageError::Corruption { .. }),
        "got {err:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}
