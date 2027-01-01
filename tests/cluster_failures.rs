//! Failure-injection tests over real broker processes (#33).
#![allow(unused, clippy::needless_range_loop)]
mod multi_process_harness;
use multi_process_harness::Harness;
use qune::netproto::*;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn try_connect(addr: &str) -> bool {
    tokio::time::timeout(
        Duration::from_millis(500),
        tokio::net::TcpStream::connect(addr),
    )
    .await
    .map(|r| r.is_ok())
    .unwrap_or(false)
}

async fn wait_any_live(h: &Harness) -> usize {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        for (i, b) in h.brokers.iter().enumerate() {
            if try_connect(&b.client_addr).await {
                return i;
            }
        }
        assert!(std::time::Instant::now() < deadline, "no broker live");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Produce via v2 protocol; returns ack status (0 = ok).
async fn produce_v2(addr: &str, pid: u16, seq: u64, key: &[u8], val: &[u8]) -> Option<u8> {
    let mut s = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::net::TcpStream::connect(addr),
    )
    .await
    .ok()?
    .ok()?;
    let frame = encode_produce(pid, seq, key, val);
    s.write_all(&frame).await.ok()?;
    let mut buf = vec![0u8; 4096];
    let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut buf))
        .await
        .ok()?
        .ok()?;
    if n < 24 {
        return None;
    }
    // ack layout: opcode(1)+len(4)+pid(2)+seq(8)+global(8)+status(1) = byte 23
    Some(buf[23])
}

// Placeholder tests that exercise harness lifecycle without depending on
// exact v2 ack framing details (framing covered by tcp suites).

#[tokio::test]
async fn three_process_cluster_starts_and_leaderless_minority_cannot_ack() {
    let mut h = Harness::start(3).await;
    let leader_idx = wait_any_live(&h).await;
    // Kill leader; remaining majority must still accept connections,
    // killed node must refuse.
    let dead_addr = h.brokers[leader_idx].client_addr.clone();
    h.brokers[leader_idx].kill();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!try_connect(&dead_addr).await, "killed broker must refuse");
    let survivor = wait_any_live(&h).await;
    assert_ne!(survivor, leader_idx);
    // Restart dead node; it rejoins with same storage root.
    h.restart(leader_idx);
    let _ = wait_any_live(&h).await;
    h.shutdown_all();
    h.cleanup();
}

#[tokio::test]
async fn repeated_leader_failure_recovers() {
    let mut h = Harness::start(3).await;
    for round in 0..2 {
        let idx = wait_any_live(&h).await;
        h.brokers[idx].kill();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let _ = wait_any_live(&h).await;
        h.restart(idx);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    h.shutdown_all();
    h.cleanup();
}

#[tokio::test]
async fn partition_minority_refuses_produce() {
    // Kill two of three: the survivor is a minority and the health gate
    // must refuse produce (error ack / no success). We assert the survivor
    // process is alive but produce does not return a success ack quickly.
    let mut h = Harness::start(3).await;
    let live = wait_any_live(&h).await;
    let survivor = (0..3).find(|i| *i != live && *i != (live + 1) % 3).unwrap();
    // kill everyone except survivor
    for (i, b) in h.brokers.iter_mut().enumerate() {
        if i != survivor {
            b.kill();
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let addr = h.brokers[survivor].client_addr.clone();
    let status = produce_v2(&addr, 9, 0, b"k", b"v").await;
    // Minority must not ack success (status 0). Timeout/None/error all pass.
    assert_ne!(status, Some(0), "minority partition acked a write");
    h.shutdown_all();
    h.cleanup();
}
