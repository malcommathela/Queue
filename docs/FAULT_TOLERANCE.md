# Fault tolerance (single-node)

Issue #17. This document describes what the current single-node broker
does when things fail. It makes no high-availability claim: there is one
process and one storage root.

## Core invariant

**No successful producer acknowledgement is emitted when durable commit
status is uncertain.** The ack path is ordered append → segment sync →
journal append+sync → ack. Any error in those steps propagates as a fatal
pipeline failure; the affected reply channels are dropped or resolved as
error acks by the supervision race in the server, never as success. If a
sync fails after bytes were written, the outcome is treated as *unknown*:
nothing assumes the record was committed or absent, the pipeline
fail-stops, and recovery re-establishes the truth from CRC-validated
journal/segment contents (torn tails truncated, valid entries replayed).

The same rule applies to consumer state: a delivery ACK is journaled and
synced before the ACK response is sent; a failed journal append (including
repair-then-fail-closed behaviour in the consumer journal) rejects the
operation with no committed-progress change.

## Failure domains and behaviour

| Failure | Detection | Behaviour |
| ------- | --------- | --------- |
| Segment append/write error (disk full, IO) | lane worker returns Err | pipeline fail-stop: health → Unhealthy, admission refused, in-flight replies resolve as errors |
| Segment sync error | `sync_active` Err (incl. sequence-checkpoint sync) | same fail-stop; record durability is *uncertain* until restart recovery scans/truncates |
| Commit-journal append/sync error | coordinator (dispatcher) task Err | same fail-stop; watermark only advances in memory after a successful sync |
| Consumer-journal append/sync error | coordinator operation Err | operation rejected (error status to client), committed progress unchanged; if tail repair also fails the journal is marked broken and further writes are rejected until restart |
| DLQ write failure | DLQ append Err | NACK rejected, record stays pending (never silently dropped, never delivered past max attempts) |
| Retention manifest/delete failure | retention run Err | intent rolled back where possible, retained start not advanced, run counted as failed |
| Corrupt sealed segment / mid-file journal corruption | recovery scan | startup fails closed (`Corruption`), no silent reset |
| Torn final record/entry | recovery scan | truncated to last valid boundary; bytes after it are never replayed |
| Task panic (lane, coordinator, handler) | JoinHandle errors surfaced by supervisors | pipeline fail-stop for dispatcher tasks; server handler panics are reported as server errors, not swallowed |
| Listener fatal accept error | accept loop exit path | handlers are signalled and joined (bounded), error propagated |
| Process termination / crash | next startup | recovery replays journals, truncates torn tails, reconciles retention intents and sequence checkpoints (see below) |

Transient vs fatal: there is no retry-and-continue for storage errors in
the producer path. A single failed segment sync, journal sync, or root
directory creation is fatal to the pipeline (health → Unhealthy) because
after such an error the durable state is uncertain; continuing could ack
work that later recovery disowns. Consumer-side retention and DLQ
operations are per-operation: they fail that operation and leave state
pending, without stopping the producer pipeline (the producer pipeline
does not depend on them), except that a broken consumer journal rejects
further consumer writes until restart.

## Supervision and health states

`PipelineHealth` (dispatcher) exposes explicit states:
`Starting → Ready → Stopped` on the clean path, any state → `Unhealthy`
on fatal error (terminal; `Ready`/`Stopped` never overwrite it).

- **Liveness** (`is_live`): Starting or Ready — the process is running and
  the pipeline has not failed.
- **Readiness** (`is_ready`): only Ready — startup recovery finished,
  lanes/coordinator/journal are assembled, and the pipeline is accepting
  work into its durable commit path. A live but not-ready (e.g.
  still-recovering) process must not be reported ready.
- Admission: the TCP server refuses new produces with an error ack once
  state is Unhealthy. During Starting, produces may enter the bounded
  ingress queue; they are only ever acked after the durable commit above,
  and resolve as errors if startup fails instead.
- No critical task is detached: lane workers, the commit coordinator, the
  server and its handlers, the legacy forwarder, and the retention task
  are all retained `JoinHandle`s. Panics surface as join errors.
- Shutdown is bounded with an escalation path: server handlers are joined
  with `HANDLER_JOIN_TIMEOUT` and aborted after it; in `main`, the
  forwarder and retention tasks are awaited up to the shutdown timeout
  and then explicitly aborted (observed for a further bounded grace
  period). Admitted produces drain to their durable ack/error resolution
  rather than being raced against shutdown (see `await_produce_reply`).

## Startup recovery validation

Startup fails closed (process exits, nothing is acked) when recovery
cannot establish a consistent state:

- commit journal: replay with CRC validation; torn tail truncated,
  mid-file corruption fatal; dedup mappings rebuilt and cross-checked
  against the legacy dedup file;
- segments: contiguous from the retained start (manifest), per-segment
  CRC/monotonic-sequence validation, torn tail only on the last segment;
- sequence checkpoints: replayed per partition; next sequence is
  `max(checkpoint floor, highest surviving record) + 1` across lanes;
- consumer journal: replayed, sessions reset (all in-flight deliveries
  become retryable), DLQ reconciliation applied;
- retention manifests: pending deletions reconciled (rollback if the
  file survives, complete if it is gone); corrupt manifest is fatal.

## Fault injection

Deterministic seams (no timing-based kill tests):

- `SegmentedLog::fail_next_append` / `fail_next_partial_append` /
  `fail_next_sync` — one-shot write, torn-write, and sync failures.
- `CommitJournal::fail_next_write` / `fail_next_sync` — one-shot journal
  write (partial) and sync failures; in-memory watermark only advances
  after a fully successful append.
- `ConsumerCoordinator::set_journal_failure` / `set_dlq_write_failure` —
  persistent consumer-journal and DLQ write failures.
- `RetentionFaults { fail_delete }` — retention deletion failures.
- Filesystem-shape failures (storage root is a regular file), injected
  accept failures (`run_server_with_config_and_accept`), and manual
  file truncation/corruption for torn-tail and mid-file cases.

Covered in `tests/fault_injection.rs` plus the pre-existing storage,
commit, journal, coordinator, retention, and lifecycle suites. Process
crash is simulated by dropping the owning objects without syncing —
equivalent to a process kill for data already handed to the OS; it is
*not* a power-loss simulation (see assumptions).

## Filesystem assumptions

- `write_all` + `sync_all` (fsync/fdatasync semantics) on segment,
  journal, checkpoint, manifest, and DLQ files, in the documented
  orders, make acknowledged data survive process crash and — on
  filesystems honouring fsync — power loss.
- Directory syncs are performed where supported (Unix); on Windows they
  are no-ops (existing convention), so rename/unlink durability across
  power loss relies on the filesystem there.
- Atomic rename (same directory) for manifest/offset/checkpoint rewrites
  where used; append-only journals elsewhere with torn-tail truncation.
- One process owns a storage root. Running two brokers on one root is
  unsupported and unsafe (no inter-process locking is taken).

## RPO / RTO (single-node, honest bounds)

- **RPO for acked writes: 0** with respect to process crash, and with
  respect to power loss modulo the fsync assumptions above. Unacked
  writes may be present or absent after recovery; producers retry with
  the same `(producer_id, producer_seq)` and dedup resolves exactly-once
  *storage* (not processing).
- **RTO**: restart time is dominated by journal/segment replay
  (O(records in journals + retained segments scanned). There is no
  standby to fail over to: RTO is operator restart time. A second node
  cannot take over a storage root safely today.

## Operator recovery procedures

1. If the process exits on startup with a corruption error, do not delete
   files to "fix" it. Copy the storage root aside; the failing path/offset
   in the error identifies the corrupt file. Recovery is only automatic
   for torn tails and declared retention intents.
2. If health is Unhealthy, the pipeline has fail-stopped: restart the
   process. Recovery replays journals and truncates torn tails; producers
   retry unacked work (dedup makes retries safe).
3. Sync/write failures usually mean disk full or failing media: free or
   replace the disk before restart, otherwise startup will fail-stop
   again at the same boundary.
4. Consumer progress after restart: committed offsets are durable;
   unacked deliveries are redelivered (at-least-once).

## What is and is not protected

Protected: acked producer records, producer dedup, consumer committed
progress, DLQ entries, retention intents, sequence monotonicity — across
process crash and (modulo fsync) power loss.

Not protected: unacked in-flight work (may or may not survive; retry is
the contract), external side effects consumers performed before ACKing,
availability (single node), multi-process access to one storage root,
and any failure that silently corrupts data below the CRC layer
(e.g. a filesystem returning fabricated successful fsyncs).
