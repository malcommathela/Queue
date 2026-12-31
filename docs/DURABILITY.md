# Durable ordered commit (Milestone 4, Issue #5)

The crash-consistent commit protocol spanning lane-local segment files, and the exact
meaning of producer acknowledgement in this broker.

## Contract

> **Producer acknowledgement means the record is part of the globally ordered durable
> commit**: its bytes are synced in its lane segment file, a commit-journal entry for
> its global sequence has been appended and synced, and every lower global sequence is
> likewise committed.

- Enqueue, `write_all`, and userspace `flush` are never acknowledgements.
- Consumers (`GroupReader`) expose only records at or below the durable watermark.
  `DurableVisibility` implements the existing `VisibilityBoundary` trait and is the
  production source; it advances only after a journal sync (coordinator) or from the
  recovered journal (startup).
- Delivery remains **at-least-once** for consumers: a consumer that processes a
  record but disconnects before committing its offset will see it again. Protocol v2
  (see below) adds producer identity + dedup for **producers**: a retry with the same
  `(producer_id, producer_seq)` after an ambiguous disconnect is resolved against the
  persisted dedup state (the unified commit journal since Issue #15; the legacy
  `producer-dedup.journal` for pre-#15 data) and acked as a duplicate with the original
  global sequence,
  storing nothing new. That makes produce effectively-once per producer sequence;
  exactly-once *delivery* to consumers is still not claimed.
- Producer sequence IDs, per-lane log offsets, physical positions, and consumer group
  offsets remain distinct concepts (see `docs/STORAGE.md`).

## Protocol ordering

For each record, in this exact order:

1. **Assign**: the single dispatcher assigns the global sequence and admits it to the
   reorder buffer window (backpressure if full).
2. **Append**: the owning lane worker appends the record to its segment (`write_all`).
3. **Sync lane**: the lane worker `sync_all`s its active segment file.
4. **Complete**: the lane publishes a completion (sequence, generation, partition,
   visible end = lane offset + 1) to the retirement coordinator.
5. **Retire**: the coordinator (single retirement authority) marks completions and
   retires only the contiguous prefix from the next unretired sequence, across lanes.
6. **Group commit**: retired entries are collected into one batch (up to
   `CommitConfig::max_batch`, waiting up to `max_wait` for more completions; default
   wait 0 drains only already-queued completions). The batch is appended to the commit
   journal in one `write_all` and the journal is `sync_all`ed. **Issue #15:** each
   v2 journal entry ALSO carries its `(producer_id, producer_seq)` mapping, so this
   single sync makes the commit AND its dedup mapping durable atomically — there is
   no separate dedup-file sync on the ack path.
7. **Publish + ack**: only after the journal sync returns does the coordinator advance
   `DurableVisibility` and send `Ack { sequence }` to the producer channel
   (`spawn_dispatcher_with_acks`). Producers using plain `spawn_dispatcher` get no acks.
   On the TCP wire, protocol v2 (`spawn_dispatcher_v2`) replies to each produce with a
   `ProduceAck` only after steps 2–6 — the dedup mapping is inside the step-6 journal
   entry, synced by the same `sync_all`. Legacy v1 frames on the same listener remain
   fire-and-forget.

Why this ordering is safe: a journal entry is never written for data that is not
already synced in its lane file (steps 2–3 precede 4–6), and visibility/acks never
precede the journal sync (step 7). A crash can therefore leave at most: synced lane
records with no journal entry (uncommitted — discarded at recovery, never acked), or a
torn journal tail (truncated at recovery). It cannot leave an acked record missing.

## Commit journal

One append-only file `<data-root>/commit.journal`, owned exclusively by the
coordinator task. Two fixed-size big-endian layouts coexist and are
dispatched strictly by the length prefix **and** version byte (Issue #15) —
read the length prefix first to know which layout you are parsing:

- **v1, 37 bytes** (no producer identity; legacy):

  | Field | Width | Notes |
  |---|---:|---|
  | Length | 4 bytes | 33 |
  | Version | 1 byte | 1 |
  | CRC32 | 4 bytes | IEEE, over version + sequence + partition + offset + visible_end |
  | Sequence | 8 bytes | Global producer sequence |
  | Partition | 4 bytes | Lane/partition id |
  | Offset | 8 bytes | Record's log offset within the partition |
  | Visible end | 8 bytes | offset + 1 |

- **v2, 48 bytes** (producer present; unified commit+dedup entry):

  | Field | Width | Notes |
  |---|---:|---|
  | Length | 4 bytes | 44 |
  | Version | 1 byte | 2 |
  | CRC32 | 4 bytes | IEEE, over version + flags + producer_id + producer_seq + sequence + partition + offset + visible_end |
  | Flags | 1 byte | only `0` or `FLAG_HAS_PRODUCER (0x01)` are valid; anything else is corruption |
  | Producer id | 2 bytes | Wire producer id |
  | Producer seq | 8 bytes | Producer sequence within that id |
  | Sequence | 8 bytes | Global producer sequence |
  | Partition | 4 bytes | Lane/partition id |
  | Offset | 8 bytes | Record's log offset within the partition |
  | Visible end | 8 bytes | offset + 1 |

A v2 entry with `flags = 0` and no producer fields does not exist: the
writer only emits v1 (flags-less, 37 bytes) when there is no producer, and
v2 with `FLAG_HAS_PRODUCER` when there is. Recovery never reinterprets a v1
entry as v2 (or vice versa); a version/length mismatch is corruption (or a
truncated final tail).

Recovery validates CRC32 per entry and the invariants the writer maintains: sequences
are contiguous from the first entry, `visible_end == offset + 1`, and each partition's
offsets are contiguous from 0. A torn final entry (partial bytes, bad length, bad
version, or CRC mismatch in the last entry) is truncated; any fault with a complete
entry after it, a sequence gap, or an offset gap is hard corruption. The recovered
durable watermark is the last contiguous entry's sequence, and per-partition visible
ends come from the journal alone.

## Recovery procedure (startup)

1. Open the journal; recover the watermark and per-partition committed ends (above).
2. Next global sequence = watermark + 1 (checked; `SequenceExhausted` at `u64::MAX`,
   never a wrap). Records in lane logs beyond their partition's committed end were
   never acked, so step 3 is safe.
3. Open each lane log (segment recovery as in `docs/STORAGE.md`) and truncate it to
   its journal-committed end (`SegmentedLog::truncate_to`), deleting later segments.
   If the journal claims records beyond the lane log's end, startup fails hard —
   that contradicts a synced commit.
4. Seed `DurableVisibility` from the journal. Consumers see exactly the recovered
   committed prefix per partition — never orphan records that crash left synced-but-
   unjournaled in lane files.

Data directories created before this milestone (lane records, no journal) recover as
watermark = none: all lane records are truncated as uncommitted. They were never
acknowledged under any protocol version, so no acked data is lost; producers must
resend.

## Group commit policy

`CommitConfig { max_batch: 64, max_wait: 0 }` by default. The journal `sync_all` is
the amortized cost: one sync commits every record retired in the batch. Lane segment
syncs are per record today (each lane syncs before completing); batching lane syncs is
a future optimization that must preserve step 3-before-4 ordering.

## Filesystem assumptions

The guarantee above holds under the usual local-filesystem contract: `write_all`
places bytes where a subsequent `sync_all` on the same file makes them durable against
process crash and OS crash/power loss, `set_len` truncation is atomic enough that the
pre-truncation length or truncated length is observed (never a mix), and rename within
one directory is atomic (consumer offset files). `sync_all` on Windows maps to
`FlushFileBuffers`. Directory-entry durability for segment files created by rotation
relies on the file sync of the containing segment plus journal-first recovery
truncation; a lost directory entry after rotation would surface as a journal-beyond-
log-name startup failure rather than silent acknowledgement loss, because the journal
sync happens after the segment sync of every record it references. No guarantee is
made against storage devices that lie about flush persistence, bit rot after sync
(CRCs detect it and recovery fails hard), or file deletion.

## Protocol v2: producer dedup over TCP

Wire format and codecs live in `src/netproto.rs`. Every v2 frame is
`opcode(1) | body_len(4 BE) | body`. Client→broker opcodes: `0x10` Produce
(`producer_id u16 | producer_seq u64 | key_len u16 | value_len u32 | key | value`),
`0x20` Fetch (`partition u32 | from_offset u64 | group_len u16 | max_records u32 | group`;
`from_offset = u64::MAX` means "the group's committed offset"), `0x30` CommitOffset.
Broker→client: `0x11` ProduceAck (`producer_id | producer_seq | global_sequence | status`:
0 committed, 1 duplicate [original sequence], 2 out-of-order [gap; nothing stored],
3 error), `0x21` FetchResponse, `0x31` CommitAck.

Semantics:

- **Dedup check at ingress** (single task, no race): a `(producer_id, producer_seq)`
  already in the dedup journal replies `duplicate` with the original global sequence
  and admits nothing. A sequence ahead of the expected next (`last+1`) replies
  `out-of-order` and stores nothing. An accepted sequence reserves its cursor in
  memory so pipelined sends from the same producer validate in order; the reservation
  is not durable — after a crash only *recorded* (synced) mappings survive. An
  unacked retry then has two possible outcomes (see the crash semantics below):
  it re-accepts and stores once, or — if its complete journal entry happened to
  survive the crash — it resolves as Duplicate and stores nothing.
- **Dedup record before ack (unified journal, Issue #15)**: the mapping
  `(producer_id, producer_seq) -> global_sequence` is written INSIDE the commit-journal
  entry (v2 frame: flags + producer_id u16 + producer_seq u64, 48 bytes total; v1
  entries without a producer stay 37 bytes and are never reinterpreted — recovery
  dispatches strictly by the length prefix and version byte). The single journal
  `sync_all` therefore makes commit and mapping durable together, before visibility
  advances and the ack leaves. Crash semantics:
  - crash **before** the journal sync **completes**: the entry was already written
    (`write_all` precedes `sync_all`), so either outcome is possible. If no complete
    entry survives (torn tail truncated at recovery), neither commit nor mapping is
    recovered and the producer's unacked retry re-accepts and stores once. If a
    complete entry *does* survive, recovery retains both its commit and its mapping,
    and the retry resolves as Duplicate with the original global sequence, storing
    nothing — at-least-once, **not exactly-once**;
  - crash **after** the sync but before ACK: commit + mapping are durable; recovery
    rebuilds the dedup maps from the journal and the retry resolves as Duplicate with
    the original global sequence, storing nothing. (Previously this window left the
    record committed-but-unmapped and the retry stored a second copy.)
  `producer-dedup.journal` is now read-only legacy fallback: pre-#15 mappings in it are
  still loaded at open, new writes never touch it, and a journal/legacy disagreement at
  open is a fatal corruption (fail-stop, no ack).
  - **Upgrade path (pre-#15 → #15):** stop producers, wait for all outstanding acks,
    shut down cleanly, and back up the data directory before upgrading. One gap
    cannot be closed by the upgrade itself: the old version could crash after
    syncing the commit journal but before syncing `producer-dedup.journal`. That
    leaves a v1 entry with no producer identity, so recovery cannot rebuild its
    mapping — if the producer retries that sequence after the upgrade, a second
    copy is stored. (The old version had the same gap; the unified journal closes
    it for all writes made *after* the upgrade.) A retry left unresolved by an
    earlier crash may therefore still be stored twice across the upgrade.
  - **Rollback is unsupported after any v2 entry is written:** the pre-#15 reader
    accepts only 37-byte v1 entries, so the old binary fails to open a journal
    containing a 48-byte v2 entry. Rollback requires restoring the pre-upgrade
    backup (which also discards everything written since the upgrade). Recovery counts (`v1_entries`,
  `v2_entries`, `dedup_mappings_rebuilt`) are logged at startup; journal append/sync
  and recovery are sampled per batch/open in `Metrics`
  (`journal_append_*` / `journal_sync_*` / `journal_recovery_*`), never per record.
- **Fetch** reads with a fresh `LogReader` per request, from an explicit offset or the
  group's committed offset, capped at the durable visibility end for the partition —
  consumers never see beyond the watermark, and records are returned in partition
  offset order. `max_records` is bounded (≤1024).
- **CommitOffset** validates against the durable end and monotonicity: committing
  below the current committed offset or above the visible end is rejected with the
  current offset; otherwise the offset file is persisted (tmp+rename+sync) and acked.
- v1/v2 demultiplexing: the server peeks the first byte (buffered reader). v2 opcodes
  are ≥ `0x10`; a v1 frame-length prefix starts with `0x00` for any frame < 16 MiB
  (max frame is 1 MiB), so the two never collide.

Covered by `tests/end_to_end.rs` (real TCP: concurrent producers, duplicate/gap
rejection, committed-offset fetch, independent groups, restart persistence of records,
sequences, dedup mappings, and group offsets).

## Fault-injection coverage

`tests/commit.rs` and `tests/dispatcher.rs` cover: journal round-trip recovery,
non-contiguous batch rejection, torn partial entry, corrupt final entry (truncated)
vs corrupt middle entry (hard error), sequence/offset gaps in the journal, acked
records surviving restart with sequences continuing monotonically, synced-but-
unjournaled lane records being discarded, journal-beyond-lane-data startup failure,
and a torn journal tail excluding the last record (and its lane bytes) after restart.
