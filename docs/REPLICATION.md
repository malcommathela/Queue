# Replication design (design only — not implemented)

Issue #17 asks for a replication design. **Nothing in this document is
implemented.** The broker today is single-node: one process, one storage
root, durability from local fsync (see `docs/FAULT_TOLERANCE.md`). No
high-availability or multi-broker claim should be made from the current
code. This document exists so a future implementation has a reviewed
baseline to build — or push back — against.

## Goals and non-goals

Goals: survive broker-process and node loss without losing acked writes;
keep the current ack invariant (no success ack without durable commit);
preserve per-partition ordering and producer dedup semantics.

Non-goals: multi-datacenter active-active writes; exactly-once consumer
*processing* (at-least-once remains); transparent storage-root sharing.

## Leader/follower vs quorum

Two candidate shapes:

1. **Single-leader + followers (async/sync variants).** One leader owns
   the commit journal and global sequence; followers replicate the
   journal. Simple ordering (one sequencer), but failover needs election
   and the leader is a throughput/availability bottleneck. Sync
   replication to ≥1 follower gives RPO 0 for machine loss at the cost of
   leader latency.
2. **Quorum (Raft-like, 3 or 5 voters).** The replicated commit journal
   is the consensus log; acks require majority replication. Tolerates
   minority loss with no external coordinator, at higher latency and
   implementation complexity (membership changes, log compaction
   interaction with segment retention).

Recommendation for this codebase: option 1 first (leader + sync
followers) is a much smaller step — the existing unified commit journal
already is a single ordered log with a watermark, which maps naturally
to a replicated log under one leader. Quorum consensus should only be
adopted if leader election/failover proves insufficient; reimplementing
consensus incorrectly is worse than a well-tested single-leader failover.

## Core design pieces (either shape)

- **Replicated commit watermark**: the future ack point is "entry durable
  on a quorum (or leader + N followers)". Followers replay the commit
  journal to rebuild dedup mappings, per-partition visible ends, and
  segment contents (segments are derived from journal-ordered appends;
  followers append/commit in journal order and truncate uncommitted
  tails exactly as today’s recovery does).
- **Write ack policy**: ack only after the chosen durability set
  confirms. Async replication (leader-only ack) must be labelled
  RPO > 0 and never described as durable.
- **Epochs and fencing**: every leadership term carries a monotonically
  increasing epoch persisted with each journal entry acknowledgment
  path. Followers reject appends from a lower epoch than the highest
  they have seen; a deposed leader cannot commit or ack (its term is
  fenced at followers and, critically, it must stop acking locally once
  it learns of a newer epoch — the current `PipelineHealth` fail-stop is
  the local mechanism to reuse).
- **Leader election**: followers time out and promote the candidate with
  the most complete journal (highest watermark, then longest log).
  Promotion requires the candidate’s journal to contain every
  previously acked entry — guaranteed if acks required majority/sync
  replication and the candidate is in that set.
- **Membership**: static voter lists first (3 nodes), changed only by
  explicit operator procedure (add learner → catch up → promote →
  retire). Dynamic membership reconfiguration is out of scope initially.
- **Failure detection**: heartbeat/lease intervals with conservative
  timeouts; false-positive promotion is prevented by epoch fencing, not
  by perfect timing.
- **Split-brain prevention**: two leaders can exist briefly during
  partitions, but only the one that can reach the durability set can ack;
  the other must fail-stop (become Unhealthy, refuse produces) rather
  than ack divergent writes. Follower append rejection by epoch is the
  enforcement point; client-visible safety comes from the ack rule.
- **Replica recovery/catch-up**: a rejoining follower truncates any
  uncommitted tail beyond the leader’s watermark (same torn-tail logic
  as local recovery), then replays the journal gap; segments are rebuilt
  or copied, then retention/consumer state follows from the journal.
- **Network partitions / quorum loss**: the minority side cannot ack
  writes (fail-stop or queue-and-timeout into error acks). Consumers may
  keep reading already-committed data on a fenced-off leader only if
  explicitly designed as stale reads; default should be fail-closed.
- **Consumer state replication**: consumer journal, DLQ, and retention
  manifests must replicate with the same ordering guarantees (they are
  part of durable state; a failover that loses a consumer ACK journal
  entry would redeliver — acceptable at-least-once — but losing a DLQ
  entry after resolving the original would lose a message, which is not
  acceptable). Simplest correct approach: replicate these journals in
  the same log stream or gate failover on their replication watermark.

## Trade-offs

| Choice | Durability | Latency | Complexity |
| ------ | ---------- | ------- | ---------- |
| Leader-only ack (async) | RPO > 0 on leader loss | lowest | lowest |
| Leader + 1 sync follower | RPO 0 for single-node loss | +1 RTT per batch | medium |
| Quorum (3 voters) | RPO 0, tolerates 1 loss without leader dependency | +1 RTT to majority | high (consensus) |

Performance notes: batching (already present) amortises the extra sync
hop; synchronous replication should piggyback on existing batch syncs,
never add a per-record RTT. Retention must never delete a segment whose
entries are not yet replicated to the durability set — the retention
visibility gate becomes `min(local durable, replicated watermark)`.

## Sequencing relative to current work

Prerequisites before any replication code: the fault-tolerance hardening
in Issue #17 (fail-stop semantics, health states, checkpointed sequence
recovery) — done. Next steps if pursued: (1) journal shipping
leader→follower with follower replay tests, (2) epoch fencing at
followers, (3) election + failover drills, (4) only then any HA claim,
backed by multi-process tests. Issue #19’s multi-broker consumer
rebalancing depends on this foundation.
