//! Bounded batch collection shared by lane appends and global retirement.
//!
//! One collector, one deadline rule (Issue #14):
//! - The wait deadline starts when the first record enters the batch and is
//!   **absolute** — later arrivals never reset or extend it.
//! - Collection stops when the batch reaches `max_batch` (hard bound) or the
//!   deadline expires, whichever comes first.
//! - `max_wait == 0` (or an effective wait of zero) drains only what is
//!   already queued via `try_recv` — never a busy loop.
//! - Channel closure ends collection promptly with what was gathered.
//!
//! Adaptation is deliberately conservative and deterministic (see
//! [`effective_wait`]): it can only *shorten* the wait relative to the
//! configured hard maximum, never extend it, and it is driven only by the
//! observable queue depth at batch start plus the previous batch size.

use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::Instant;

/// Hard upper bound for any batch size (lane or journal).
pub const MAX_BATCH_SIZE: usize = 1024;
/// Hard upper bound for any configured collection wait.
pub const MAX_BATCH_WAIT: Duration = Duration::from_secs(10);

/// Validated batching policy for one collection stage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BatchPolicy {
    /// Hard maximum records per batch. Must be `1..=MAX_BATCH_SIZE`.
    pub max_batch: usize,
    /// Hard maximum collection wait, from the first record. Must be
    /// `<= MAX_BATCH_WAIT`. Zero means "drain only what is already queued".
    pub max_wait: Duration,
    /// Enable the conservative adaptation in [`effective_wait`].
    pub adaptive: bool,
}

impl Default for BatchPolicy {
    /// 64 records / **zero wait**, adaptive-ready — preserves the pre-#14
    /// lane behaviour (`try_recv` drain, no artificial collection wait).
    /// A non-zero `max_wait` is opt-in: waiting for coalescing trades ack
    /// latency for batch size and must not be the silent default.
    fn default() -> Self {
        Self {
            max_batch: 64,
            max_wait: Duration::ZERO,
            adaptive: true,
        }
    }
}

impl BatchPolicy {
    pub fn new(max_batch: usize, max_wait: Duration, adaptive: bool) -> Self {
        Self {
            max_batch,
            max_wait,
            adaptive,
        }
    }

    /// Fixed (non-adaptive) policy at the given hard limits.
    pub fn fixed(max_batch: usize, max_wait: Duration) -> Self {
        Self::new(max_batch, max_wait, false)
    }

    pub fn validate(&self) -> Result<(), crate::storage::StorageError> {
        if self.max_batch == 0 || self.max_batch > MAX_BATCH_SIZE {
            return Err(crate::storage::StorageError::InvalidConfig(
                "batch max_batch must be within 1..=1024",
            ));
        }
        if self.max_wait > MAX_BATCH_WAIT {
            return Err(crate::storage::StorageError::InvalidConfig(
                "batch max_wait must be <= 10s",
            ));
        }
        Ok(())
    }
}

/// Effective collection wait for a new batch.
///
/// Rules (all bounded by `max_wait`, deterministic, no controller state
/// beyond `last_batch_size`):
/// - Non-adaptive: always `max_wait`.
/// - Queue already has items waiting (`queued > 0`): the batch will fill
///   quickly from the backlog. NOTE: this still waits the full `max_wait`
///   for *additional* arrivals after the backlog drains, so it can add ack
///   latency to the first record of the batch — it is not free.
/// - Queue empty and the previous batch coalesced (`last_batch_size > 1`):
///   arrivals are demonstrably bursty, so wait — but only half the maximum.
/// - Queue empty and the previous batch was a singleton (or this is the
///   first batch): waiting has no evidence of paying off; at the Phase 2
///   operating points a partner record arrives only after a client
///   round-trip, far beyond `max_wait`. Return zero (drain queued only),
///   which removes the dead wait from sparse-traffic tail latency.
pub fn effective_wait(policy: &BatchPolicy, queued: usize, last_batch_size: usize) -> Duration {
    if !policy.adaptive || policy.max_wait.is_zero() {
        return policy.max_wait;
    }
    if queued > 0 {
        return policy.max_wait;
    }
    if last_batch_size > 1 {
        policy.max_wait / 2
    } else {
        Duration::ZERO
    }
}

/// Collect one batch. `first` is the record that starts the batch (already
/// received by the caller, blocking); the deadline is taken as it enters
/// the batch here. Returns `(items, closed, collect_elapsed)` where
/// `collect_elapsed` is pure collection time (excludes any later append or
/// sync work the caller performs).
pub async fn collect_batch<T>(
    first: T,
    rx: &mut mpsc::Receiver<T>,
    policy: &BatchPolicy,
    last_batch_size: usize,
) -> (Vec<T>, bool, Duration) {
    let started = Instant::now();
    let queued = rx.len();
    let wait = effective_wait(policy, queued, last_batch_size);
    let mut items = Vec::with_capacity(policy.max_batch.min(64));
    items.push(first);
    if items.len() >= policy.max_batch {
        return (items, false, started.elapsed());
    }
    if wait.is_zero() {
        loop {
            if items.len() >= policy.max_batch {
                return (items, false, started.elapsed());
            }
            match rx.try_recv() {
                Ok(item) => items.push(item),
                Err(mpsc::error::TryRecvError::Empty) => return (items, false, started.elapsed()),
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    return (items, true, started.elapsed())
                }
            }
        }
    }
    // One absolute deadline from the first item; never extended by arrivals.
    let deadline = started + wait;
    loop {
        if items.len() >= policy.max_batch {
            return (items, false, started.elapsed());
        }
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => return (items, false, started.elapsed()),
            next = rx.recv() => match next {
                Some(item) => items.push(item),
                None => return (items, true, started.elapsed()),
            },
        }
    }
}

#[cfg(test)]
mod unit {
    use super::*;

    #[test]
    fn effective_wait_rules() {
        let p = BatchPolicy::new(64, Duration::from_millis(10), true);
        assert_eq!(effective_wait(&p, 0, 0), Duration::ZERO);
        assert_eq!(effective_wait(&p, 0, 1), Duration::ZERO);
        assert_eq!(effective_wait(&p, 0, 5), Duration::from_millis(5));
        assert_eq!(effective_wait(&p, 3, 1), Duration::from_millis(10));
        assert_eq!(effective_wait(&p, 3, 0), Duration::from_millis(10));
        let fixed = BatchPolicy::fixed(64, Duration::from_millis(10));
        assert_eq!(effective_wait(&fixed, 0, 1), Duration::from_millis(10));
        // Never exceeds the hard maximum.
        for queued in [0usize, 1, 100] {
            for last in [0usize, 1, 2, 64] {
                assert!(effective_wait(&p, queued, last) <= p.max_wait);
            }
        }
    }

    #[test]
    fn policy_validation_bounds() {
        assert!(BatchPolicy::new(0, Duration::ZERO, true)
            .validate()
            .is_err());
        assert!(BatchPolicy::new(MAX_BATCH_SIZE + 1, Duration::ZERO, true)
            .validate()
            .is_err());
        assert!(
            BatchPolicy::new(1, MAX_BATCH_WAIT + Duration::from_millis(1), true)
                .validate()
                .is_err()
        );
        assert!(BatchPolicy::new(1, MAX_BATCH_WAIT, true).validate().is_ok());
        assert!(BatchPolicy::new(MAX_BATCH_SIZE, Duration::ZERO, false)
            .validate()
            .is_ok());
    }
}
