use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub struct Metrics {
    pub connections_accepted: AtomicU64,
    pub connections_rejected: AtomicU64,
    pub frames_received: AtomicU64,
    pub frames_rejected: AtomicU64,
    pub receiver_closed: AtomicU64,
    pub records_admitted: AtomicU64,
    pub records_retired: AtomicU64,
    pub journal_batches: AtomicU64,
    pub idle_timeouts: AtomicU64,
    /// Gauge: connections currently holding a semaphore permit.
    pub active_connections: AtomicU64,
    pub duplicate_produces: AtomicU64,
    pub out_of_order_produces: AtomicU64,
    pub fetch_requests: AtomicU64,
    pub fetch_records_served: AtomicU64,
    /// Fatal pipeline failures (lane/coordinator/storage); >0 ⇒ unhealthy.
    pub pipeline_failures: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MetricsSnapshot {
    pub connections_accepted: u64,
    pub connections_rejected: u64,
    pub frames_received: u64,
    pub frames_rejected: u64,
    pub receiver_closed: u64,
    pub records_admitted: u64,
    pub records_retired: u64,
    pub journal_batches: u64,
    pub idle_timeouts: u64,
    pub active_connections: u64,
    /// retired - admitted (saturating); >0 only transiently in flight.
    pub in_flight: u64,
    /// admitted records not yet retired at snapshot time.
    pub lag_records: u64,
    pub duplicate_produces: u64,
    pub out_of_order_produces: u64,
    pub fetch_requests: u64,
    pub fetch_records_served: u64,
    pub pipeline_failures: u64,
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn inc(&self, counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_n(&self, counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    pub fn dec(&self, counter: &AtomicU64) {
        counter.fetch_sub(1, Ordering::Relaxed);
    }

    /// Prometheus-text rendering (stable names; safe to scrape).
    pub fn prometheus(&self) -> String {
        let s = self.snapshot();
        let mut out = String::new();
        for (name, help, val) in [
            (
                "chronos_connections_accepted_total",
                "Accepted TCP connections",
                s.connections_accepted,
            ),
            (
                "chronos_connections_rejected_total",
                "Connections rejected at limit",
                s.connections_rejected,
            ),
            (
                "chronos_frames_received_total",
                "Frames decoded",
                s.frames_received,
            ),
            (
                "chronos_frames_rejected_total",
                "Frames rejected",
                s.frames_rejected,
            ),
            (
                "chronos_records_admitted_total",
                "Records assigned a sequence",
                s.records_admitted,
            ),
            (
                "chronos_records_retired_total",
                "Records durably committed (journal synced)",
                s.records_retired,
            ),
            (
                "chronos_journal_batches_total",
                "Commit journal batches synced",
                s.journal_batches,
            ),
            (
                "chronos_idle_timeouts_total",
                "Connections closed on idle timeout",
                s.idle_timeouts,
            ),
            (
                "chronos_active_connections",
                "Connections currently open",
                s.active_connections,
            ),
            (
                "chronos_lag_records",
                "Admitted but not yet retired",
                s.lag_records,
            ),
            (
                "chronos_pipeline_failures_total",
                "Fatal pipeline failures (unhealthy when > 0)",
                s.pipeline_failures,
            ),
        ] {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {val}\n"
            ));
        }
        out
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let admitted = self.records_admitted.load(Ordering::Relaxed);
        let retired = self.records_retired.load(Ordering::Relaxed);
        let lag = admitted.saturating_sub(retired);
        MetricsSnapshot {
            connections_accepted: self.connections_accepted.load(Ordering::Relaxed),
            connections_rejected: self.connections_rejected.load(Ordering::Relaxed),
            frames_received: self.frames_received.load(Ordering::Relaxed),
            frames_rejected: self.frames_rejected.load(Ordering::Relaxed),
            receiver_closed: self.receiver_closed.load(Ordering::Relaxed),
            records_admitted: admitted,
            records_retired: retired,
            journal_batches: self.journal_batches.load(Ordering::Relaxed),
            idle_timeouts: self.idle_timeouts.load(Ordering::Relaxed),
            active_connections: self.active_connections.load(Ordering::Relaxed),
            in_flight: lag,
            lag_records: lag,
            duplicate_produces: self.duplicate_produces.load(Ordering::Relaxed),
            out_of_order_produces: self.out_of_order_produces.load(Ordering::Relaxed),
            fetch_requests: self.fetch_requests.load(Ordering::Relaxed),
            fetch_records_served: self.fetch_records_served.load(Ordering::Relaxed),
            pipeline_failures: self.pipeline_failures.load(Ordering::Relaxed),
        }
    }
}
