//! Deterministic three-broker multi-process harness (#33).
//! Spawns independent qune processes (separate storage roots, real TCP),
//! drives them via the v2 protocol, kills/restarts them, and partitions
//! via firewall-free Raft RPC blocking at the OS level is not assumed:
//! partitions are simulated by process stop + minority submit attempts.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!("qune-mp-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::create_dir_all(&root);
    root
}

async fn free_addr() -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    drop(l);
    a.to_string()
}

pub struct Broker {
    pub id: u64,
    pub client_addr: String,
    pub rpc_addr: String,
    pub root: PathBuf,
    pub child: Option<Child>,
}

impl Broker {
    pub fn kill(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
    pub fn alive(&self) -> bool {
        self.child.as_ref().is_some_and(|c| {
            // poll via try_wait is &mut; approximate with child presence
            let _ = c;
            true
        })
    }
}

pub struct Harness {
    pub brokers: Vec<Broker>,
    pub peers_spec: String,
    bin: PathBuf,
}

impl Harness {
    pub async fn start(n: usize) -> Self {
        let bin = std::env::var("QUNE_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|_| {
                // cargo test builds the binary beside the test exe in target/debug
                // Walk up from target/debug/build/qune/<hash>/test.exe to target/debug/qune
                let mut p = std::env::current_exe().unwrap();
                for _ in 0..5 {
                    p.pop();
                }
                p.join(if cfg!(windows) { "qune.exe" } else { "qune" })
            });
        assert!(
            bin.exists(),
            "qune binary not found at {bin:?}; run cargo build first"
        );
        let mut brokers = Vec::new();
        let mut peers: BTreeMap<u64, String> = BTreeMap::new();
        for i in 0..n {
            let rpc = free_addr().await;
            peers.insert(i as u64 + 1, rpc);
        }
        let peers_spec: String = peers
            .iter()
            .map(|(id, a)| format!("{id}={a}"))
            .collect::<Vec<_>>()
            .join(",");
        for i in 0..n {
            let id = i as u64 + 1;
            let client = free_addr().await;
            let root = temp_root(&format!("node{id}"));
            let mut b = Broker {
                id,
                client_addr: client.clone(),
                rpc_addr: peers[&id].clone(),
                root,
                child: None,
            };
            b.spawn(&bin, &peers_spec, i == 0);
            brokers.push(b);
        }
        let mut h = Harness {
            brokers,
            peers_spec,
            bin,
        };
        h.wait_ready().await;
        h
    }

    async fn wait_ready(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let mut ok = 0;
            for b in &self.brokers {
                if tokio::net::TcpStream::connect(&b.client_addr).await.is_ok() {
                    // Probe by connecting (server accepts); count only if process spawned
                    ok += 1;
                }
            }
            if ok >= 1 {
                // At least leader election needs time; give grace via wait_leader poll in tests
                break;
            }
            assert!(Instant::now() < deadline, "brokers did not start");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    pub fn restart(&mut self, idx: usize) {
        let bin = self.bin.clone();
        let spec = self.peers_spec.clone();
        let b = &mut self.brokers[idx];
        b.kill();
        b.spawn(&bin, &spec, false);
    }

    pub fn shutdown_all(&mut self) {
        for b in &mut self.brokers {
            b.kill();
        }
    }
    pub fn cleanup(&self) {
        for b in &self.brokers {
            let _ = std::fs::remove_dir_all(&b.root);
        }
    }
}

impl Broker {
    fn spawn(&mut self, bin: &Path, peers_spec: &str, initialize: bool) {
        let child = Command::new(bin)
            .arg(&self.client_addr)
            .arg(&self.root)
            .env("QUNE_CLUSTER_NODE_ID", self.id.to_string())
            .env("QUNE_CLUSTER_PEERS", peers_spec)
            .env(
                "QUNE_CLUSTER_INITIALIZE",
                if initialize { "1" } else { "0" },
            )
            .env("QUNE_CONSUMER_ACK_TIMEOUT_MS", "5000")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn broker");
        self.child = Some(child);
    }
}
