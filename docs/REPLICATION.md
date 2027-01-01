# Replication and distributed coordination — consistency contract (Issue #28)

Status: **design + tested pure core only. No replication is implemented
and no multi-broker support is claimed.** This document replaces the
earlier preliminary sketch. It records (1) what the current code actually
does at every durable boundary, (2) the contract a replication design
must satisfy, (3) the evaluated options, and (4) the prerequisite work
that must land — each with tests — before any HA claim could be made.

## 1. Investigation: current durable transitions

Traced from the code (all paths on `main` after #17/#19):

| # | Transition | Durable record | Ack rule today |
| - | ---------- | -------------- | -------------- |
| 1 | Producer sends record | ingress channel (volatile) | — |
| 2 | Global sequence assigned | reorder buffer admission (volatile reservation) | — |
| 3 | Lane appends record to segment | segment file `write_all` (unsynced) | — |
| 4 | Lane syncs segment + sequence checkpoint | `sync_active`: checkpoint entry synced, then segment synced | — |
| 5 | Coordinator retires in sequence order | commit journal entry appended **and synced** (`append_batch_timed`) | watermark/visibility advance in memory only after sync |
| 6 | Producer ACK | oneshot reply | only after step 5 |
| 7 | Dedup mapping | inside the same journal entry (v2), synced at step 5 | duplicate retry after crash resolves to original sequence |
| 8 | Consumer session join/fence | consumer-journal `KIND_JOIN` synced | join ack after sync |
| 9 | Delivery exposed | `KIND_DELIVER` (attempt + delivery id) synced **before** fetch response | attempt cannot be reset by restart |
| 10 | Consumer ACK | `KIND_ACK` synced before ACK response | committed offset journaled first |
| 11 | Consumer NACK / expiry | `KIND_NACK` synced before response | retry never exposes next attempt early |
| 12 | Dead-letter | DLQ entry synced, then consumer-journal `KIND_DEAD` synced | original resolves only after both |
| 13 | Group membership change | `KIND_GROUP_JOIN/LEAVE` synced, then per-partition `KIND_JOIN` fences synced | epoch/ownership durable before responses |
| 14 | Retention deletion | manifest intent synced → unlink → dir sync → completion synced | retained start never advances early |

Key structural facts that constrain any replication design:

- **The commit journal entry carries no payload** (`sequence, partition,
  offset, visible_end, producer`). Record bytes exist only in the
  leader's segment files at ack time. Replicating the journal alone
  cannot rebuild follower segments; a payload-carrying replication log
  (or segment transfer) is required. This is the single largest gap.
- **Segments are written before the journal commit** (lane append →
  completion → journal). A follower cannot simply replay "the journal";
  it must receive record payloads in an order that lets it append to its
  own segments and then apply the same journal entries.
- **There are several independent durable streams**: commit journal,
  per-partition sequence checkpoints, consumer-state journal, DLQ
  journal, retention manifests, partition-count metadata. Failover must
  not lose or reorder across streams in ways that break invariants
  (e.g. DLQ resolved but DLQ entry lost; committed offset ahead of the
  records it references).
- **One dispatcher process is the sole sequencer.** Global order,
  dedup, and per-partition offsets all derive from that single writer.
  Replication therefore replicates a *single-writer log*, which is
  exactly the shape Raft leaders produce — no multi-writer conflict
  resolution is needed for the producer path.

## 2. Consistency contract

Answers to the eleven contract questions. "Committed" below means
*replication-committed* under the future protocol, not merely locally
synced.

1. **Committed entry**: a replication-log entry containing (global
   sequence, partition, offset, visible_end, producer identity, record
   key/value) that is durably persisted on a majority of voters
   (including the leader) — and, once a leader exists, whose term/index
   chain is contiguous from the previous committed entry.
2. **Producer ACK**: emitted only after the entry is replication-
   committed **and** applied locally in sequence order (segment append +
   journal sync on the leader, as today). Never on leader-local sync
   alone (unless explicitly configured as RPO>0 async, which must be a
   separate, loudly-labelled mode — default off).
3. **Replica count**: majority of configured voters must persist before
   ack (3 voters → 2; 5 → 3). Followers persist before replying.
4. **Quorum unavailable**: no acks. The leader fail-stops admission
   (health → Unhealthy, error acks), exactly like today’s storage
   failure path. Reads of already-committed data may continue only if
   explicitly designed as stale reads; default fail-closed.
5. **Election**: candidate increments term, persists vote-state
   (`current_term`, `voted_for`) before requesting votes, votes for
   itself, and needs a majority of grants from voters whose logs are
   not more up-to-date (`src/replication.rs`: term-then-index
   comparison). Randomized timeouts desynchronise candidates.
6. **Stale leaders**: a leader that discovers a higher term (RPC reply,
   heartbeat failure with higher term) steps down immediately, stops
   acking, and marks the pipeline Unhealthy. Followers reject appends
   with term < current_term. Two leaders can briefly coexist during a
   partition, but only the majority-side one can commit/ack; the
   minority leader’s entries are uncommitted and will be truncated.
7. **Follower recovery/catch-up**: on restart the follower reloads its
   vote-state, truncates any uncommitted divergent tail (entries beyond
   the leader’s prev-log check), then accepts AppendEntries from the
   leader’s nextIndex, repairing gaps via conflict hints
   (`check_append`/`reconcile_append` semantics in `src/replication.rs`).
8. **Producer dedup across failover**: dedup mappings live inside commit
   journal entries, which are replication-committed before ack. A new
   leader’s journal therefore contains every acked mapping; recovery
   rebuilds dedup from the journal exactly as today. Unacked entries a
   dead leader created may be truncated — producers retry with the same
   `(producer_id, producer_seq)` and re-accept cleanly.
9. **Consumer ACKs / DLQ across failover**: consumer-journal and DLQ
   transitions must be part of the replicated state, sequenced by the
   leader (single-writer again makes this tractable: consumer ops are
   already serialized by the coordinator). A consumer ACK may be
   reported only after its journal entry is replication-committed; a
   DLQ resolution only after both the DLQ entry and the resolution are
   committed. Failover may therefore redeliver (at-least-once) but
   cannot lose a DLQ-resolved record or resurrect an acked one beyond
   the existing duplicate semantics.
10. **Membership/ownership serialization**: group membership changes go
    through the leader’s replicated log so all brokers (and any future
    consumer-facing nodes) see one epoch order. Per-partition ownership
    fences (generation increments) are committed entries. A stale owner
    on an old leader cannot commit ownership changes on the majority
    side; its local generation bumps are uncommitted and discarded.
11. **Ordering across migration**: per-key ordering is preserved iff
    routing (partition-count/epoch) is itself replicated state applied
    atomically with the entries it governs. Partition expansion must
    therefore be a log entry that takes effect at a specific global
    sequence boundary: entries before it route by the old epoch, entries
    after by the new one. No entry may be routed by two epochs.

## 3. Options evaluated

### A. Raft-as-a-library (recommended if this proceeds)

Use a maintained Raft implementation (e.g. the `raft` crate) for
election, log replication, and membership, implementing only its
storage/transport traits over our files and TCP.

Pros: the safety-critical core (election restriction, log matching,
commit rules) is battle-tested; membership changes and snapshotting are
solved problems. Cons: substantial integration — our segment/journal
files become the Raft storage and snapshot mechanism; the
payload-carrying log format, transport, supervision, and multi-process
test harness are still ours to build. Our global-sequence journal maps
cleanly onto Raft log indexes (entry index = global sequence position),
which is a genuine fit.

### B. Home-grown single-leader replication

Leader appends only; followers replicate; majority vote for election;
epoch fencing. This is a restricted Raft (leaders are sole writers per
term), and its safety reduces to three rules, now implemented as pure
tested functions in `src/replication.rs`: persistent one-vote-per-term
with term adoption, the up-to-date restriction, and majority counting —
plus log-matching append checks.

Pros: no dependency; matches the existing single-sequencer design;
the pure core is small and deterministically testable. Cons: every
subtlety (pre-vote, learner promotion, snapshot/install, membership
reconfiguration, message reordering/duplication over TCP) becomes our
bug to find. The prompt for this issue explicitly forbids home-grown
consensus without rigorous justification; **justification is not met
for other thresholds** — option B is acceptable only as a stepping
stone with the pure-core tests plus the multi-process suite below, and
option A is preferred for anything destined for production claims.

### C. Async leader→follower shipping (no quorum)

Simplest, but acks are leader-local: RPO > 0 on leader loss. Rejected
as the default; acceptable only as an explicitly labelled durability
mode, never described as HA.

**Decision:** pursue A (Raft library) for any production claim; B’s
pure core in `src/replication.rs` serves as the executable spec for the
election/reconciliation rules and regression tests either way. No
option is implemented beyond that core in this change.

## 4. Failure matrix (required scenarios → contract behaviour)

| Scenario | Behaviour under the contract |
| -------- | ---------------------------- |
| Leader crashes immediately before ack | Entry may be committed on a majority or not; producer got no ack → retries with same producer seq; dedup resolves either way. No acked data lost. |
| Leader crashes immediately after ack | Entry was majority-committed before ack → survives; new leader contains it. |
| Network partition (minority side) | Minority cannot reach majority → no commits, no acks, fail-stop. Majority side elects/continues. |
| Two competing candidates | At most one wins a term (one vote per voter per term + majority intersection); loser’s term is fenced by higher-term adoptions. |
| Delayed/stale replication messages | Term checks reject stale appends/votes; prev-log checks reject mismatched retries; idempotent re-delivery is safe. |
| Follower restarts with divergent tail | Tail beyond leader’s log is truncated on reconcile; committed prefix never truncated (majority intersection + election restriction). |
| Leader + one follower lost (3 voters) | No majority → write unavailability (correctness over availability). Reads fail-closed by default. |
| Consumer ACK races rebalance | Ownership change is a sequenced, fenced transition; ACKs from the old generation are rejected; committed progress carries over; in-flight redelivers. Today’s single-node semantics, preserved across failover by replicating the transition. |
| Retention races replication | Retention gate becomes `min(local visible_end, replication-committed watermark)`; a segment is deletable only when its entries are committed on a majority **and** the new leader is guaranteed to hold them. Manifests remain local derived state, rebuilt/reconciled from the committed watermark. |
| Membership change during recovery | Membership entries are log entries: a recovering node replays to the committed watermark before voting-serving or accepting appends; in-flight membership changes past the watermark are simply not yet effective. |

## 5. What "done" requires (prerequisite issues)

Created from this design (see GitHub):

1. Payload-carrying replication log format (v2 journal entries or a
   parallel replication log) + follower segment rebuild/truncate,
   preserving today’s local recovery semantics.
2. Inter-broker transport, cluster configuration, process supervision,
   and health integration (majority-aware readiness).
3. Consumer-state replication stream (consumer journal, DLQ, membership
   epochs) sequenced by the leader with the ack rules in §2.9–2.10.
4. Multi-process test harness (spawn 3 brokers, deterministic fault
   injection: kill/partition/delay) proving the §4 matrix.

Only after (1)–(4) pass may HA, zero-data-loss (under the stated
failure model), or multi-broker support be claimed. Online partition
expansion additionally requires epoch-versioned routing (§2.11) and is
gated on the same harness.

## 6. Non-goals and limitations

- No multi-datacenter or active-active writes.
- No exactly-once consumer processing (at-least-once remains).
- No claim that the pure core in `src/replication.rs` is a consensus
  implementation: it has no transport, no timers, no persistence of the
  log itself, and no leader/append loop. It is the tested specification
  of the election and reconciliation rules.
- Current single-node behaviour, formats, and protocols are unchanged
  by this document and the pure core.
