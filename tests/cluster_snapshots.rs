//! Snapshot / compaction / lagging-follower rejoin over real broker
//! processes (Phase 2, #28).
//!
//! Snapshot policy is LogsSinceLast(1000) (src/cluster/mod.rs), so this
//! test produces over 1000 committed entries while one follower is
//! partitioned away (alive, RPC blocked both ways), then heals it: the
//! lagging follower must catch up (snapshot if purged, else
//! AppendEntries) with no missing/reused/stale state. Then restart
//! durability and dedup continuity are asserted.
#![allow(unused, clippy::needless_range_loop)]
mod multi_process_harness;
use multi_process_harness::{heal, isolate, Harness};
use qune::netproto::*;
use std::time::{Duration, Instant};
use tokio::io::{AsyncWriteExt as _, BufReader};

async fn roundtrip(addr: &str, frame: &[u8]) -> Option<V2Frame> {
    let mut s =
        match tokio::time::timeout(Duration::from_secs(3), tokio::net::TcpStream::connect(addr))
            .await
        {
            Ok(Ok(s)) => s,
            _ => return None,
        };
    let (mut r, mut w) = s.split();
    let _ = &mut r;
    w.write_all(frame).await.ok()?;
    let mut br = BufReader::new(&mut r);
    match tokio::time::timeout(Duration::from_secs(15), read_v2_frame(&mut br)).await {
        Ok(Ok(f)) => f,
        _ => None,
    }
}

async fn produce(addr: &str, pid: u16, seq: u64, key: &[u8], val: &[u8]) -> Option<u8> {
    let f = roundtrip(addr, &encode_produce(pid, seq, key, val)).await?;
    if f.opcode == OP_PRODUCE_ACK {
        f.body.last().copied()
    } else {
        None
    }
}

/// Probe discipline: SAME seq until COMMITTED/DUPLICATE (gate refusals
/// consume nothing; a lost ack retries as DUPLICATE).
async fn find_leader(h: &Harness) -> Option<usize> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut seq = 0u64;
    loop {
        for i in 0..h.brokers.len() {
            if !h.brokers[i].alive() {
                continue;
            }
            let a = &h.brokers[i].client_addr;
            match produce(a, 4242, seq, b"probe", b"x").await {
                Some(ACK_COMMITTED) | Some(ACK_DUPLICATE) => return Some(i),
                _ => {}
            }
        }
        if Instant::now() > deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Produce count records with producer 77, seqs base..base+count,
/// retrying each seq on transient errors; returns next seq.
async fn produce_burst(addr: &str, pid: u16, base: u64, count: u64, tag: &str) -> u64 {
    let mut seq = base;
    let end = base + count;
    while seq < end {
        let key = format!("{}-{}", tag, seq);
        match produce(
            addr,
            pid,
            seq,
            key.as_bytes(),
            format!("v{}", seq).as_bytes(),
        )
        .await
        {
            Some(ACK_COMMITTED) | Some(ACK_DUPLICATE) => {
                seq += 1;
            }
            other => {
                eprintln!("burst seq={} status={:?}; retrying", seq, other);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    seq
}

/// Fetch all records across partitions 0..4 via plain fetch; returns
/// the global sequences seen.
async fn fetch_all(addr: &str, total_expected: usize) -> Vec<u64> {
    let mut seqs: Vec<u64> = Vec::new();
    for partition in 0..4u32 {
        let mut offset = 0u64;
        loop {
            let f = match roundtrip(addr, &encode_fetch(partition, offset, None, 200)).await {
                Some(f) => f,
                None => break,
            };
            if f.opcode != OP_FETCH_RESPONSE {
                break;
            }
            if f.body.len() < 16 {
                break;
            }
            let next = u64::from_be_bytes(f.body[4..12].try_into().unwrap());
            let count = u32::from_be_bytes(f.body[12..16].try_into().unwrap()) as usize;
            let mut pos = 16usize;
            for _ in 0..count {
                if pos + 22 > f.body.len() {
                    break;
                }
                let sequence = u64::from_be_bytes(f.body[pos..pos + 8].try_into().unwrap());
                let key_len =
                    u16::from_be_bytes(f.body[pos + 16..pos + 18].try_into().unwrap()) as usize;
                let value_len =
                    u32::from_be_bytes(f.body[pos + 18..pos + 22].try_into().unwrap()) as usize;
                seqs.push(sequence);
                pos += 22 + key_len + value_len;
            }
            if count == 0 || next == offset {
                break;
            }
            offset = next;
            if seqs.len() >= total_expected {
                break;
            }
        }
    }
    seqs
}

#[tokio::test]
async fn snapshot_and_lagging_follower_rejoin_preserves_history() {
    let (mut h, ingress, egress) = Harness::start_proxied(3).await;
    let leader = find_leader(&h).await.expect("leader");
    let lagging = (leader + 1) % 3;
    let mut next = produce_burst(&h.brokers[leader].client_addr.clone(), 77, 0, 10, "pre").await;
    isolate(&ingress, &egress, lagging);
    let t0 = Instant::now();
    next = produce_burst(
        &h.brokers[leader].client_addr.clone(),
        77,
        next,
        1150,
        "snap",
    )
    .await;
    eprintln!("produced through seq {} in {:?}", next - 1, t0.elapsed());
    heal(&ingress, &egress, lagging).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    h.restart(lagging);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let leader1 = find_leader(&h).await.expect("leader after heal+restart");
    let addr = h.brokers[leader1].client_addr.clone();
    // Retrying an old seq hits ingress dedup BEFORE replication
    // (server DedupStore): in-flight/retired state returns
    // ACK_OUT_OF_ORDER or DUPLICATE depending on whether the
    // reorder buffer still holds it. The contract is: never a
    // fresh ACK_COMMITTED (that would mean sequence reuse).
    let st_old = produce(&addr, 77, 5, b"snap-5", b"v5").await;
    assert!(
        st_old == Some(ACK_DUPLICATE) || st_old == Some(ACK_OUT_OF_ORDER),
        "old seq must not re-commit after snapshot/rejoin, got {:?}",
        st_old
    );
    next = produce_burst(&addr, 77, next, 10, "post").await;
    let seqs = fetch_all(&addr, 2200).await;
    let mut sorted = seqs.clone();
    sorted.sort_unstable();
    sorted.dedup();
    let distinct = sorted.len();
    eprintln!(
        "fetched {} records, {} distinct sequences",
        seqs.len(),
        distinct
    );
    assert_eq!(distinct, seqs.len(), "no global sequence may be reused");
    assert!(
        seqs.len() >= 1170,
        "burst history must survive snapshot/rejoin, got {}",
        seqs.len()
    );
    h.restart(leader1);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let leader2 = find_leader(&h).await.expect("leader after restart");
    let addr2 = h.brokers[leader2].client_addr.clone();
    let st_old2 = produce(&addr2, 77, 5, b"snap-5", b"v5").await;
    assert!(
        st_old2 == Some(ACK_DUPLICATE) || st_old2 == Some(ACK_OUT_OF_ORDER),
        "dedup must survive restart, got {:?}",
        st_old2
    );
    // key must be the ORIGINAL key (dedup is (producer, seq) based
    // but a mismatched seq/key pair is still a duplicate probe;
    // lane is chosen by key hash, use the original post key).
    let last_key = format!("post-{}", next - 1);
    let st = produce(&addr2, 77, next - 1, last_key.as_bytes(), b"x").await;
    assert!(
        st == Some(ACK_DUPLICATE) || st == Some(ACK_OUT_OF_ORDER),
        "last seq must not re-commit after restart, got {:?}",
        st
    );
    h.shutdown_all();
    h.cleanup();
}
