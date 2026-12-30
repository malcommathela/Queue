//! Runnable consumer using the committed-visibility API (in-process):
//!   cargo run --example consumer -- data my-group 0
//! Args: [storage_root] [group_id] [partition]
//! Reads only durably-committed records behind the group offset, then
//! commits through each delivered record (at-least-once: a crash before
//! commit causes redelivery).
use chronos_mq::commit::{CommitJournal, DurableVisibility};
use chronos_mq::consumer::{GroupId, GroupReader};
use chronos_mq::storage::{PartitionId, SegmentConfig};
use std::env;
use std::path::PathBuf;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let root = PathBuf::from(args.get(1).map(String::as_str).unwrap_or("data"));
    let group = GroupId::new(args.get(2).map(String::as_str).unwrap_or("demo-group"))?;
    let partition = PartitionId(args.get(3).and_then(|s| s.parse().ok()).unwrap_or(0));

    // Recover the durable watermark; consumers never see beyond it.
    let journal = CommitJournal::open(&root).await?;
    let visibility = Arc::new(DurableVisibility::new());
    visibility.seed_from_journal(&journal);
    println!(
        "journal: {} entries, watermark {:?}",
        journal.entry_count(),
        journal.watermark()
    );

    let mut reader = GroupReader::open(
        &root,
        group.clone(),
        partition,
        visibility.clone() as Arc<dyn chronos_mq::consumer::VisibilityBoundary>,
        SegmentConfig::default(),
    )
    .await?;
    println!(
        "group={} partition={} committed={} visible_end={} lag={}",
        group.as_str(),
        partition,
        reader.committed_offset(),
        reader.lag().0.saturating_add(reader.committed_offset().0),
        reader.lag()
    );
    let mut n = 0;
    while let Some(record) = reader.next_record().await? {
        println!(
            "offset={} seq={} key={:?} value={:?}",
            record.offset,
            record.producer_sequence,
            String::from_utf8_lossy(&record.key),
            String::from_utf8_lossy(&record.value)
        );
        reader.commit_through(&record).await?;
        n += 1;
    }
    println!(
        "consumed {n} record(s); group offset now {}",
        reader.committed_offset()
    );
    Ok(())
}
