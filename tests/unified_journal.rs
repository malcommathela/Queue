//! Issue #15: unified commit+dedup journal.
//!
//! Covers: v2 round-trip + dedup rebuild, legacy v1 journal recovery
//! (never reinterpreted), torn/corrupt tail handling, crash-before-sync /
//! crash-after-sync-before-ACK semantics at the pipeline level, duplicate
//! retry after restart resolving from the journal alone, and legacy
//! dedup-file fallback for pre-#15 data.

use chronos_mq::commit::{
    encode_entry, CommitConfig, CommitJournal, DurableVisibility, IngressAck, IngressMessage,
    JournalEntry, ENTRY_BYTES, ENTRY_BYTES_V2, JOURNAL_FILE_NAME, JOURNAL_VERSION,
    JOURNAL_VERSION_V2,
};
use chronos_mq::dispatcher::{spawn_dispatcher_v2_supervised, DispatcherConfig, PipelineHealth};
use chronos_mq::metrics::Metrics;
use chronos_mq::netproto::{DedupStore, DedupVerdict};
use chronos_mq::storage::{LogOffset, PartitionId, SegmentConfig};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root =
        std::env::temp_dir().join(format!("chronos-unified-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn v2_entry(
    sequence: u64,
    partition: u32,
    offset: u64,
    producer: Option<(u16, u64)>,
) -> JournalEntry {
    JournalEntry {
        sequence,
        partition: PartitionId(partition),
        offset: LogOffset(offset),
        visible_end: LogOffset(offset + 1),
        producer,
    }
}

/// v2 entries round-trip; recovery rebuilds dedup mappings from the journal.
#[tokio::test]
async fn v2_roundtrip_rebuilds_dedup() {
    let root = temp_root("v2-roundtrip");
    {
        let mut j = CommitJournal::open(&root).await.unwrap();
        j.append_batch(&[
            v2_entry(0, 0, 0, Some((7, 0))),
            v2_entry(1, 1, 0, Some((9, 0))),
            v2_entry(2, 0, 1, Some((7, 1))),
            v2_entry(3, 0, 2, None), // v1-encoded (no producer)
        ])
        .await
        .unwrap();
    }
    let j = CommitJournal::open(&root).await.unwrap();
    assert_eq!(j.watermark(), Some(3));
    assert_eq!(j.recovery().v2_entries, 3);
    assert_eq!(j.recovery().v1_entries, 1);
    assert_eq!(j.recovery().dedup_mappings_rebuilt, 3);
    assert_eq!(
        j.dedup_mappings,
        vec![((7, 0), 0), ((9, 0), 1), ((7, 1), 2)]
    );
    // Seeding a fresh DedupStore from the journal makes retries Duplicate.
    let mut store = DedupStore::open(&root).await.unwrap();
    store.seed_from_journal(&j.dedup_mappings).unwrap();
    assert!(matches!(
        store.check(7, 1),
        DedupVerdict::Duplicate { global_sequence: 2 }
    ));
    assert!(matches!(store.check(9, 0), DedupVerdict::Duplicate { .. }));
    assert!(matches!(store.check(7, 2), DedupVerdict::Accept));
    let _ = std::fs::remove_dir_all(&root);
}

/// Encode sizes: v1 entry is ENTRY_BYTES with version 1; v2 is ENTRY_BYTES_V2.
#[test]
fn entry_encodings_are_versioned_and_distinct() {
    let v1 = encode_entry(&v2_entry(0, 0, 0, None));
    assert_eq!(v1.len(), ENTRY_BYTES);
    assert_eq!(v1[4], JOURNAL_VERSION);
    let v2 = encode_entry(&v2_entry(0, 0, 0, Some((3, 4))));
    assert_eq!(v2.len(), ENTRY_BYTES_V2);
    assert_eq!(v2[4], JOURNAL_VERSION_V2);
}

/// Legacy v1-only journal file (written byte-for-byte as pre-#15 code did)
/// recovers identically: watermark/ends correct, no dedup mappings invented.
#[tokio::test]
async fn legacy_v1_journal_recovers_without_reinterpretation() {
    let root = temp_root("legacy-v1");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(JOURNAL_FILE_NAME);
    let mut bytes = Vec::new();
    bytes.extend(encode_entry(&v2_entry(0, 0, 0, None)));
    bytes.extend(encode_entry(&v2_entry(1, 0, 1, None)));
    std::fs::write(&path, &bytes).unwrap();
    let j = CommitJournal::open(&root).await.unwrap();
    assert_eq!(j.watermark(), Some(1));
    assert_eq!(j.visible_end(PartitionId(0)), LogOffset(2));
    assert_eq!(j.recovery().v1_entries, 2);
    assert_eq!(j.recovery().v2_entries, 0);
    assert!(
        j.dedup_mappings.is_empty(),
        "v1 entries must not invent dedup mappings"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Torn tail (partial v2 entry at EOF) is truncated; committed prefix survives.
#[tokio::test]
async fn torn_v2_tail_truncated_prefix_survives() {
    let root = temp_root("torn-v2");
    {
        let mut j = CommitJournal::open(&root).await.unwrap();
        j.append_batch(&[v2_entry(0, 0, 0, Some((1, 0)))])
            .await
            .unwrap();
    }
    // Append a partial v2 entry (simulate crash mid-write).
    let path = root.join(JOURNAL_FILE_NAME);
    let mut f = tokio::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .await
        .unwrap();
    let full = encode_entry(&v2_entry(1, 0, 1, Some((1, 1))));
    f.write_all(&full[..20]).await.unwrap();
    f.sync_all().await.unwrap();
    drop(f);
    let j = CommitJournal::open(&root).await.unwrap();
    assert_eq!(j.watermark(), Some(0));
    assert_eq!(j.entry_count(), 1);
    assert!(j.recovery().torn_tail_truncated_bytes > 0);
    let _ = std::fs::remove_dir_all(&root);
}

/// Corrupt non-final v2 entry (bad CRC mid-file) is fatal, not silently skipped.
#[tokio::test]
async fn corrupt_midfile_v2_entry_is_fatal() {
    let root = temp_root("corrupt-v2");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(JOURNAL_FILE_NAME);
    let mut bytes = encode_entry(&v2_entry(0, 0, 0, Some((1, 0))));
    let mut bad = encode_entry(&v2_entry(1, 0, 1, Some((1, 1))));
    bad[15] ^= 0xFF; // corrupt payload -> CRC mismatch, non-final
    bytes.extend(bad);
    bytes.extend(encode_entry(&v2_entry(2, 0, 2, Some((1, 2)))));
    std::fs::write(&path, &bytes).unwrap();
    let res = CommitJournal::open(&root).await;
    assert!(res.is_err(), "mid-file corruption must fail recovery");
    let _ = std::fs::remove_dir_all(&root);
}

fn dispatcher_config(root: PathBuf, metrics: Option<Arc<Metrics>>) -> DispatcherConfig {
    DispatcherConfig {
        storage_root: root,
        lane_count: 2,
        lane_capacity: 64,
        segment_config: SegmentConfig::default(),
        reorder_capacity: 1024,
        completion_capacity: 64,
        commit: CommitConfig {
            max_batch: 8,
            max_wait: Duration::from_millis(1),
            adaptive: false,
        },
        lane_batch: chronos_mq::batching::BatchPolicy::default(),
        metrics,
    }
}

async fn produce(tx: &mpsc::Sender<IngressMessage>, pid: u16, pseq: u64, key: &str) -> IngressAck {
    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
    tx.send(IngressMessage {
        key: key.as_bytes().to_vec(),
        value: b"v".to_vec(),
        producer: Some((pid, pseq)),
        resp: Some(resp_tx),
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(20), resp_rx)
        .await
        .expect("ack timeout")
        .expect("reply dropped")
}

/// End-to-end: produce, shut down, restart on the same storage root, retry
/// the same producer seq — must resolve as Duplicate with the original
/// global sequence, sourced from the unified journal (no dedup file sync
/// was needed for the mapping to survive). Also asserts the legacy dedup
/// file was NOT written by the new path (size 0 entries) while the journal
/// contains v2 entries.
#[tokio::test]
async fn restart_duplicate_retry_resolves_from_unified_journal() {
    let root = temp_root("restart-dup");

    // Run 1: produce (1,0) and (1,1).
    {
        let (tx, rx) = mpsc::channel::<IngressMessage>(64);
        let handle = spawn_dispatcher_v2_supervised(
            rx,
            dispatcher_config(root.clone(), None),
            Arc::new(DurableVisibility::new()),
            Arc::new(PipelineHealth::new()),
        )
        .unwrap();
        let a0 = produce(&tx, 1, 0, "k").await;
        assert_eq!(a0.status, 0);
        let a1 = produce(&tx, 1, 1, "k").await;
        assert_eq!(a1.status, 0);
        assert_eq!(a1.global_sequence, a0.global_sequence + 1);
        drop(tx);
        let outcomes = tokio::time::timeout(Duration::from_secs(20), handle)
            .await
            .expect("shutdown timeout")
            .unwrap()
            .unwrap();
        assert_eq!(outcomes.iter().map(|o| o.records_appended).sum::<u64>(), 2);
    }

    // Journal on disk: 2 v2 entries; legacy dedup file has no new entries.
    let j = CommitJournal::open(&root).await.unwrap();
    assert_eq!(j.recovery().v2_entries, 2);
    assert_eq!(j.dedup_mappings.len(), 2);
    drop(j);
    let dedup_path = root.join("producer-dedup.journal");
    let dedup_len = std::fs::metadata(&dedup_path).map(|m| m.len()).unwrap_or(0);
    assert_eq!(
        dedup_len, 0,
        "unified path must not write the legacy dedup file"
    );

    // Run 2 (restart): retry (1,0) -> Duplicate with original global seq.
    {
        let (tx, rx) = mpsc::channel::<IngressMessage>(64);
        let handle = spawn_dispatcher_v2_supervised(
            rx,
            dispatcher_config(root.clone(), None),
            Arc::new(DurableVisibility::new()),
            Arc::new(PipelineHealth::new()),
        )
        .unwrap();
        let retry = produce(&tx, 1, 0, "k").await;
        assert_eq!(
            retry.status, 1,
            "retry after restart must be Duplicate, got {retry:?}"
        );
        assert_eq!(retry.global_sequence, 0);
        // Next fresh seq still accepted in order.
        let a2 = produce(&tx, 1, 2, "k").await;
        assert_eq!(a2.status, 0);
        assert_eq!(a2.global_sequence, 2);
        drop(tx);
        let _ = tokio::time::timeout(Duration::from_secs(20), handle)
            .await
            .expect("shutdown timeout")
            .unwrap()
            .unwrap();
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Legacy fallback: a storage root whose journal has ONLY v1 entries but
/// whose legacy dedup file has mappings (pre-#15 writes) — dedup still
/// resolves duplicates after restart from the legacy file.
#[tokio::test]
async fn legacy_dedup_file_fallback_for_pre15_data() {
    let root = temp_root("legacy-fallback");
    // Run 1 (simulated pre-#15): write v1 journal entry + legacy dedup via
    // the still-available DedupStore::record path manually.
    {
        let mut j = CommitJournal::open(&root).await.unwrap();
        j.append_batch(&[v2_entry(0, 0, 0, None)]).await.unwrap();
        let mut store = DedupStore::open(&root).await.unwrap();
        store.record(4, 0, 0).await.unwrap();
    }
    // Restart: duplicate (4,0) resolves from legacy file.
    let mut store = DedupStore::open(&root).await.unwrap();
    let j = CommitJournal::open(&root).await.unwrap();
    store.seed_from_journal(&j.dedup_mappings).unwrap();
    assert!(matches!(
        store.check(4, 0),
        DedupVerdict::Duplicate { global_sequence: 0 }
    ));
    let _ = std::fs::remove_dir_all(&root);
}

/// Disagreement between legacy file and journal mapping is fail-stop.
#[tokio::test]
async fn journal_legacy_dedup_disagreement_is_fatal() {
    let root = temp_root("disagree");
    {
        let mut store = DedupStore::open(&root).await.unwrap();
        store.record(2, 0, 99).await.unwrap();
    }
    let mut store = DedupStore::open(&root).await.unwrap();
    let err = store.seed_from_journal(&[((2, 0), 0)]);
    assert!(err.is_err(), "conflicting mappings must fail seeding");
    let _ = std::fs::remove_dir_all(&root);
}

/// Metrics: with the unified path, journal sync samples exist and dedup
/// sync samples stay ZERO (no second sync on ack path).
#[tokio::test]
async fn unified_path_has_no_dedup_sync_samples() {
    let root = temp_root("metrics-no-dedup-sync");
    let metrics = Arc::new(Metrics::new());
    let (tx, rx) = mpsc::channel::<IngressMessage>(64);
    let handle = spawn_dispatcher_v2_supervised(
        rx,
        dispatcher_config(root.clone(), Some(metrics.clone())),
        Arc::new(DurableVisibility::new()),
        Arc::new(PipelineHealth::new()),
    )
    .unwrap();
    for i in 0..5u64 {
        let ack = produce(&tx, 8, i, "k").await;
        assert_eq!(ack.status, 0);
    }
    assert!(
        metrics.journal_sync_samples.load(Ordering::Relaxed) >= 1,
        "journal sync must be sampled"
    );
    assert_eq!(
        metrics.dedup_sync_samples.load(Ordering::Relaxed),
        0,
        "dedup sync must be gone from the unified ack path"
    );
    drop(tx);
    let _ = tokio::time::timeout(Duration::from_secs(20), handle)
        .await
        .expect("shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// CodeRabbit #23 (commit.rs:392): a length prefix sized for v1 (33) with a
/// version byte damaged to 2 must NOT panic the recovery slicer. Final entry
/// truncates; non-final is Corruption. (Pre-fix: buf[9..48] on a 37B buffer.)
#[tokio::test]
async fn v1_length_with_v2_version_byte_does_not_panic() {
    let root = temp_root("vlen-mismatch");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(JOURNAL_FILE_NAME);
    // Valid v1 entry, then version byte flipped to 2 (length still 33).
    let mut bad = encode_entry(&v2_entry(1, 0, 1, None));
    bad[4] = JOURNAL_VERSION_V2;
    let mut bytes = encode_entry(&v2_entry(0, 0, 0, None));
    bytes.extend(bad);
    std::fs::write(&path, &bytes).unwrap();
    // Final entry: must truncate, not panic, prefix survives.
    let j = CommitJournal::open(&root).await.unwrap();
    assert_eq!(j.watermark(), Some(0));
    assert_eq!(j.entry_count(), 1);
    let _ = std::fs::remove_dir_all(&root);

    // Non-final: another valid entry follows -> Corruption, still no panic.
    let root = temp_root("vlen-mismatch-mid");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(JOURNAL_FILE_NAME);
    let mut bad = encode_entry(&v2_entry(1, 0, 1, None));
    bad[4] = JOURNAL_VERSION_V2;
    let mut bytes = encode_entry(&v2_entry(0, 0, 0, None));
    bytes.extend(bad);
    bytes.extend(encode_entry(&v2_entry(2, 0, 2, None)));
    std::fs::write(&path, &bytes).unwrap();
    assert!(
        CommitJournal::open(&root).await.is_err(),
        "non-final version/length mismatch must be Corruption"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// CodeRabbit #23 (commit.rs:317): a complete v1 entry with damaged length
/// followed by a short fragment must NOT be silently truncated as one tail
/// (the old code used a 48B allowance for every damaged length).
#[tokio::test]
async fn damaged_length_v1_entry_plus_fragment_is_corruption_not_tail() {
    let root = temp_root("dmg-len-v1");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(JOURNAL_FILE_NAME);
    let mut damaged = encode_entry(&v2_entry(0, 0, 0, None));
    damaged[0] ^= 0xFF; // corrupt length prefix only
    let mut bytes = damaged;
    bytes.extend_from_slice(&[0xAB; 8]); // torn fragment of the NEXT write
    std::fs::write(&path, &bytes).unwrap();
    // Total remaining = 37+8=45 <= 48 (old allowance) but > 37 (v1 size):
    // must be Corruption, not a silent truncate dropping the v1 entry.
    assert!(
        CommitJournal::open(&root).await.is_err(),
        "complete v1 entry + fragment must not truncate as one tail"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// CodeRabbit #23 (commit.rs:412): unknown v2 flag bits (e.g. 0x03, 0xFF)
/// with a VALID CRC must be rejected, not silently decoded as producer.
#[tokio::test]
async fn v2_unknown_flag_bits_rejected() {
    for flags in [0x03u8, 0xFF, 0x02] {
        let root = temp_root("badflags");
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join(JOURNAL_FILE_NAME);
        let mut e = encode_entry(&v2_entry(0, 0, 0, Some((1, 0))));
        e[9] = flags;
        // Recompute CRC over version..end like the writer does.
        // crc field is bytes 5..9; data = version byte + bytes[9..]
        let mut crc_data = Vec::with_capacity(e.len() - 9);
        crc_data.push(e[4]);
        crc_data.extend_from_slice(&e[9..]);
        let crc = chronos_mq::storage::crc32(&crc_data);
        e[5..9].copy_from_slice(&crc.to_be_bytes());
        std::fs::write(&path, &e).unwrap();
        assert!(
            CommitJournal::open(&root).await.is_err(),
            "flags={flags:#04x} must be rejected"
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}

/// CodeRabbit #23 major (netproto.rs:527): record_in_memory must keep
/// last_seq monotonic. Admit 0 and 1 (check reserves), commit 0, then a
/// retry of 1 must NOT be re-accepted (pre-fix it was: last_seq rewound to
/// 0, retry passed check, double-journaled, journal unopenable).
#[tokio::test]
async fn record_in_memory_keeps_last_seq_monotonic() {
    let root = temp_root("mono-lastseq");
    let mut store = DedupStore::open(&root).await.unwrap();
    assert!(matches!(store.check(3, 0), DedupVerdict::Accept));
    assert!(matches!(store.check(3, 1), DedupVerdict::Accept));
    store.record_in_memory(3, 0, 0);
    // Retry of in-flight seq 1: must NOT be Accept (out-of-order or dup).
    let verdict = store.check(3, 1);
    assert!(
        !matches!(verdict, DedupVerdict::Accept),
        "in-flight retry re-accepted after earlier commit: {verdict:?}"
    );
    // And seq 2 (next after the reservation) IS acceptable.
    assert!(matches!(store.check(3, 2), DedupVerdict::Accept));
    let _ = std::fs::remove_dir_all(&root);
}

/// End-to-end version of the major finding: two produces admitted for one
/// producer, first commits, retry of the second (still in flight on another
/// connection) must not double-store; journal reopens cleanly afterwards.
#[tokio::test]
async fn inflight_retry_after_earlier_commit_does_not_poison_journal() {
    let root = temp_root("inflight-retry");
    {
        let (tx, rx) = mpsc::channel::<IngressMessage>(64);
        let handle = spawn_dispatcher_v2_supervised(
            rx,
            dispatcher_config(root.clone(), None),
            Arc::new(DurableVisibility::new()),
            Arc::new(PipelineHealth::new()),
        )
        .unwrap();
        // Two concurrent in-flight produces from same producer via two tx clones.
        let tx2 = tx.clone();
        let (r0_tx, r0_rx) = tokio::sync::oneshot::channel();
        let (r1_tx, r1_rx) = tokio::sync::oneshot::channel();
        tx.send(IngressMessage {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            producer: Some((4, 0)),
            resp: Some(r0_tx),
        })
        .await
        .unwrap();
        tx2.send(IngressMessage {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            producer: Some((4, 1)),
            resp: Some(r1_tx),
        })
        .await
        .unwrap();
        let a0 = tokio::time::timeout(Duration::from_secs(20), r0_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a0.status, 0);
        // Retry seq1 while original may still be in flight: whatever the
        // verdict, it must not store a second copy — proven below by the
        // journal reopening and containing exactly 2 mappings.
        let (rr_tx, rr_rx) = tokio::sync::oneshot::channel();
        tx.send(IngressMessage {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            producer: Some((4, 1)),
            resp: Some(rr_tx),
        })
        .await
        .unwrap();
        let _retry = tokio::time::timeout(Duration::from_secs(20), rr_rx)
            .await
            .unwrap()
            .unwrap();
        let a1 = tokio::time::timeout(Duration::from_secs(20), r1_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a1.status, 0);
        drop(tx);
        drop(tx2);
        let _ = tokio::time::timeout(Duration::from_secs(20), handle)
            .await
            .expect("shutdown timeout")
            .unwrap()
            .unwrap();
    }
    // Journal must reopen cleanly with exactly the two committed mappings.
    let j = CommitJournal::open(&root).await.unwrap();
    assert_eq!(
        j.dedup_mappings.len(),
        2,
        "retry double-stored: {:?}",
        j.dedup_mappings
    );
    drop(j);
    let _ = std::fs::remove_dir_all(&root);
}
