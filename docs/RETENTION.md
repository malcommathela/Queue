# Configurable retention and safe segment deletion

Issue #18 adds opt-in retention for sealed log segments. Retention is
**disabled by default**: with no limits configured, nothing is ever
deleted and behaviour is identical to earlier versions.

## Configuration

`RetentionPolicy` (`src/retention.rs`), configured in `main` via
environment:

| Variable | Meaning | Default |
| -------- | ------- | ------- |
| `QUNE_RETENTION_MAX_BYTES_PER_PARTITION` | Total retained segment bytes per partition | unset (no limit) |
| `QUNE_RETENTION_MAX_AGE_SECS` | Age of a sealed segment (from creation) after which it becomes deletable | unset |
| `QUNE_RETENTION_MAX_SEALED_SEGMENTS` | Maximum number of sealed segments kept per partition | unset |
| `QUNE_RETENTION_GROUP_EXPIRY_SECS` | Inactivity after which a reliable consumer group stops pinning segments | unset (never expires) |
| `QUNE_RETENTION_INTERVAL_SECS` | Retention task interval | 300 |

Validation at startup: a set age or group expiry must be non-zero; invalid
values fail startup instead of being silently ignored. The legacy
`CHRONOS_`-prefixed spellings of every `QUNE_` variable are still accepted
as aliases by the binary.

### Policy precedence

The three size/age/count limits combine as a **union**: a sealed segment
becomes a deletion candidate when *any* configured limit is exceeded for
it (partition bytes over the cap, segment age over the cap, or sealed
count over the cap). Candidates are then gated, oldest first, by two hard
rules that always win over policy:

1. **Durability**: the segment end must be at or below the partition's
   durable visibility boundary.
2. **Consumer pinning**: every applicable consumer group must have
   committed at or beyond the segment end, unless the group is expired by
   the group-expiry policy (below).

Deletion is strictly oldest-first and stops at the first segment blocked
by either gate, keeping the log contiguous. The active segment is never
deleted. Offsets are never rewritten and surviving segment filenames are
unchanged.

## Consumer pinning and expiry

Before deletion, retention computes the minimum committed offset across:

- reliable groups from `ConsumerCoordinator::consumer_pins` (includes
  groups that joined but never committed — they pin at their committed
  offset, initially the retained start for brand-new groups);
- legacy groups from `list_legacy_committed` offset files.

An active reliable session always pins. An inactive reliable group pins
until `QUNE_RETENTION_GROUP_EXPIRY_SECS` has elapsed since its last
activity (join/fetch/ACK/NACK); after that it no longer blocks deletion.
Legacy groups have no activity timestamps and always pin. If no group
pins a partition, only the durability gate applies.

### Expired offsets

A consumer whose committed/requested offset is below the retained start
never silently skips records:

- `LogReader`/`GroupReader` return `OffsetOutOfRange { offset, start, end }`
  naming the retained start and log end.
- The reliable coordinator returns `OffsetExpired` (protocol status 6);
  ACK/NACK for expired offsets are rejected the same way.
- Legacy fetch returns an empty response positioned at the retained start
  (next_offset = retained start) and logs a warning.

A **brand-new** group (no journal state, no legacy offset file) starts at
the retained start — the earliest available offset — rather than erroring.

## Crash-safe deletion

Each partition has a `retention.manifest` (versioned, CRC-protected,
atomically rewritten via temp file + sync + rename + directory sync)
tracking `retained_start` and an optional pending deletion
`{base, target_start}`. Deleting one segment is a transaction:

1. Persist and sync the deletion intent.
2. Delete the segment file (not-found counts as already deleted).
3. Sync the containing directory.
4. Persist completion (`retained_start = target_start`, intent cleared).

Recovery (`reconcile_retention_manifest`, run when a `SegmentedLog` opens
and at the start of every retention run):

- intent present, file still present → roll back (clear intent); nothing
  was deleted, `retained_start` unchanged;
- intent present, file gone → complete (`retained_start = target_start`);
- no intent → use the manifest as-is.

A corrupt manifest fails closed: log opening and retention both error
rather than guessing. Deletion failures (permissions, injected faults)
roll the intent back and report failure without advancing the retained
start. Directory sync is a no-op on non-Unix platforms (existing project
convention).

`SegmentedLog` and `LogReader` now support non-zero starts: recovery
requires the first segment base to equal the retained start and rejects
unexplained gaps as corruption. Storage directories without a manifest
open exactly as before (retained start 0). Appending after retention
continues at the existing end offset; `recover_next_sequence` starts each
lane at its retained start.

### Producer-sequence checkpoint

Scanning surviving records is not a safe way to reconstruct the next
global sequence once retention can delete the records holding the highest
sequences (e.g. a crash after rotation created an empty active segment,
followed by retention of the sealed segments). Each partition therefore
also has a `sequence.checkpoint` append-only journal (same
length/version/CRC framing as the other journals; torn final entry
truncated, mid-file corruption fatal). Ordering:

1. `SegmentedLog::append` records the sequence in memory.
2. `sync_active` first appends+syncs a checkpoint entry for the highest
   sequence so far, then syncs the segment. A sequence is therefore
   checkpoint-durable before any caller can treat its record as durable.
3. Recovery takes the maximum of the checkpoint floor and the highest
   surviving record; the checkpoint only ever grows and is never deleted
   by retention (it is not a `.seg` file), so the floor cannot regress.
   A checkpoint ahead of the surviving records (crash between checkpoint
   sync and segment sync) simply leaves a harmless sequence gap.
4. Directories predating the checkpoint have no file: recovery falls back
   to the surviving-record scan, exactly as before.

Known recovery edge: if a crash occurs after the file deletion but before
the directory sync is durable, the file may reappear; recovery then rolls
back the intent and keeps the segment — safe, and a later run retries.

## Metrics

Updated only by retention runs (never by scraping), exposed in snapshots
and Prometheus output:

- `qune_storage_bytes`, `qune_retained_bytes`,
  `qune_retained_segments`, `qune_oldest_retained_offset`,
  `qune_newest_durable_offset` — gauges from the last completed run
  across partitions;
- `qune_retention_runs_total`, `qune_retention_failures_total`,
  `qune_segments_deleted_total`, `qune_bytes_reclaimed_total`,
  `qune_segments_blocked_by_consumer_total`,
  `qune_segments_blocked_by_durability_total`,
  `qune_segments_blocked_by_policy_total` — counters.

## Boundaries: dedup and DLQ

Segment retention deletes only sealed segment payload files. It never
touches:

- the producer commit journal or dedup history (unified journal /
  `producer-dedup.journal`). Dedup mappings therefore live as long as the
  journal retention (currently unbounded) — retaining mappings longer than
  payloads is safe (a duplicate retry resolves to its original sequence)
  but means dedup cleanup, if ever needed, requires its own explicit
  policy tied to journal compaction;
- the dead-letter journal (`dead-letter.journal`). DLQ retention is a
  separate concern with its own future policy; segment retention does not
  affect DLQ entries or their idempotency, and DLQ records keep their
  original offsets even after the payload segment is gone.

## Operational limitations

- Retention runs as a periodic task in `main` when enabled; it is not run
  by the dispatcher lanes. Concurrent reliable fetches may briefly fail
  while a deletion transaction is in flight for their partition
  (fail-closed `LogReader` behaviour); they succeed after completion.
- Segment ages use filesystem creation/modification metadata, so very
  large `max_age` values are only as accurate as the filesystem timestamps.
- Group expiry relies on coordinator last-activity timestamps, which reset
  to broker-start time on recovery (a fresh expiry window).
- Segment deletion while a long-lived `LogReader` has the file open is
  platform-dependent (POSIX allows unlink; Windows may fail the delete,
  which retention reports as a failure and retries next run).
