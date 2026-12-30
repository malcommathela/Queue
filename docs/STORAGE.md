# Segmented log storage and consumer groups (Milestone 2)

Design decisions, on-disk formats, and the delivery contract introduced by Issue #2.
This milestone stores records per lane and tracks consumer progress. It does **not**
implement the cross-lane durable commit protocol: that is Milestone 4 (Issue #5), and
nothing here should be read as a durability guarantee.

## Three distinct positions

| Concept | Type | Meaning |
|---|---|---|
| Producer sequence ID | `u64` on the record | Global ID assigned once by the single dispatcher (Milestone 1). Inside one partition these are strictly increasing but not contiguous. |
| Log offset | `LogOffset(u64)` per partition | Ordinal of a record within its partition log, starting at 0. Also the index consumers commit. |
| Physical position | segment + byte offset | Where bytes sit in files. Returned by `SegmentedLog::append` as `LogPosition`; not used by consumers. |

## Layout

```text
<data-root>/
  partition-000000/                 one directory per lane/partition
    00000000000000000000.seg        sealed/active segment files
    00000000000000000007.seg
  partition-000001/
    ...
  offsets/
    <group-id>/
      partition-000000.offset       committed next offset for this group+partition
```

Segment filenames are the segment's base log offset (the offset of its first record),
zero-padded to 20 digits. There is no separate index/manifest file in this milestone:
segment order, base offsets, and record counts are recovered by scanning. The filename
base must equal the cumulative record count of all preceding segments; a mismatch is
corruption. Segment metadata kept in memory is per segment (base, size, record count,
creation time), never per record, and readers stream one record at a time so memory is
bounded by the largest permitted record, not by log size.

Retention: sealed segments are retained indefinitely in this milestone. Nothing is
deleted automatically; the naming scheme is the hook a future retention policy uses to
drop whole sealed segments. A consumer offset pointing into a deleted segment would
fail explicitly rather than silently skip records.

## Record format v1

All integers are unsigned big-endian. Explicit versioning beats implicit layout.

| Field | Width | Notes |
|---|---:|---|
| Record length | 4 bytes | Bytes following this field: `21 + key_len + value_len` |
| Format version | 1 byte | Currently `1` |
| CRC32 | 4 bytes | IEEE CRC32 over version + sequence + lengths + key + value (everything after the length and CRC fields) |
| Producer sequence | 8 bytes | Global dispatcher sequence ID |
| Key length | 4 bytes | Must be >= 1 |
| Value length | 4 bytes | May be 0 |
| Key | variable | Opaque |
| Value | variable | Opaque |

Total record size is bounded by `SegmentConfig::max_record_size` (default 1 MiB + 64
bytes, matching ingress frame limits). Lengths are validated with checked arithmetic
before the body is allocated. Appends require strictly increasing producer sequences
within a partition, matching the dispatcher's per-lane ordering invariant.

## Segments and rotation

Each partition has exactly one writer: its lane worker owns the `SegmentedLog`.
Rotation happens before an append when the active segment is non-empty and either

- `active_size + record_size > max_segment_size` (default 64 MiB), or
- the segment's age exceeds `max_segment_age` when configured.

A single record larger than `max_segment_size` is allowed and occupies its own segment;
the following append rotates. Sealed segments are never modified by the writer.

## Recovery

`SegmentedLog::open` scans every segment record by record, validating version,
lengths, CRC32, and sequence monotonicity, and cross-checking filename base offsets.

- **Sealed segment fault** (truncation, CRC mismatch, bad version/length, non-monotonic
  sequence, base-offset mismatch): hard `StorageError::Corruption`. Open fails; nothing
  is truncated or hidden.
- **Active (last) segment torn tail**: a fault is treated as a torn write only when
  it is safely classifiable as one: the record is truncated by EOF (partial header or
  body), or it has a plausible declared length and is the final record in the file
  (its declared end reaches EOF). The file is truncated to the last valid record and
  the report (`RecoveryReport`) records how many bytes were removed. This assumes
  records are written with a single `write_all` per record, so a torn record can only
  appear at the tail, its length field when fully present is exact, and a short read
  is always a truncation. Anything else — an implausible length, a CRC/version error
  with a complete record after it, a non-monotonic sequence — fails hard as corruption
  even in the active segment, because truncating there could silently discard records
  that were validly written after the fault.
- A reader that meets a partial record in the active segment reports "nothing available
  yet" and retries from the same byte position; a CRC-invalid complete record is an
  error for readers too. Readers never truncate: only the owning writer's recovery does.

Records are recovered (and the lane's visibility watermark published to the recovered
end offset) when a lane opens its log at startup. The dispatcher also recovers the next
global producer sequence as max(recovered sequences) + 1 across all partitions before
assigning new IDs; exhaustion is an error, never a wrap.

## Durability (what is and is not claimed)

- `append` performs `write_all` to the OS. It does **not** `sync_all`/`fsync`. Data can
  be lost by an OS crash or power failure even though it was CRC-valid when written.
- Rotation flushes userspace buffers (`flush`), which still is not a disk sync.
- The in-memory visibility watermark described below therefore means "appended and
  CRC-valid in the local log", **not** "durable" and not "globally committed in
  sequence order across lanes". Issue #5 must replace the watermark source with a
  crash-consistent commit protocol before any durable acknowledgement exists.
- Offset commits `sync_all` the temporary offset file before renaming it into place
  (plus a directory sync on Unix). Because offsets can be synced while record writes
  are not, a power loss could leave a committed consumer offset beyond the recovered
  log end; opening a `GroupReader` then fails with `OffsetOutOfRange` instead of
  silently skipping the missing records.

## Visibility

Consumers never read the log directly. `GroupReader` gates every record through a
`VisibilityBoundary` watermark: `visible_end(partition)` is the exclusive log offset up
to which records may be delivered. The trait is the seam for Issue #5 — a durable
implementation can return the recovered global commit boundary mapped per partition
without changing the consumer API.

The only implementation in this milestone is `InMemoryVisibility`: lane workers advance
it after each successful append, and it resets on restart (recovered records become
visible again after validation, subject to the durability caveat above). It is
monotonic per partition by construction; custom implementations must also be monotonic,
because delivery checks the watermark once before fetching a record.

## Consumer groups and delivery semantics

Delivery is **at-least-once**:

- `GroupReader::next_record` returns the record at the reader's position if it is below
  the visibility watermark, and advances the in-memory position. It does not commit.
- `commit(offset)` persists the next offset to deliver. Offsets may only move forward,
  and only up to what this reader has actually delivered; regressions and commits beyond
  delivered records are errors.
- On restart a new `GroupReader` for the same group resumes at the persisted offset, so
  records delivered but not committed are delivered again (duplicates). Commit after
  processing each record to bound replay to roughly one record.
- Groups are fully independent: each group+partition pair has its own offset file and
  its own reader position over the same segments.
- Group IDs are restricted to `[A-Za-z0-9._-]{1,64}` (excluding `.` and `..`) because
  they become directory names.

Offset file format (13 bytes, big-endian): `version u8 = 1`, `offset u64`,
`crc32 u32` over the first 9 bytes. Persistence writes `*.offset.tmp`, syncs it, then
renames atomically over `*.offset`. A corrupt offset file (bad length, version, or CRC)
is a hard error on open — it is never silently reset to zero, which would hide data
loss behind replay.

## Configuration

`SegmentConfig`: `max_segment_size` (64 MiB), `max_segment_age` (`None` by default),
`max_record_size` (1 MiB + 64). `DispatcherConfig` carries `storage_root` (default
`data`) alongside the lane counts; the binary accepts the data directory as its second
argument.

## Known limitations

- No `fsync` of segment data, no group commit, no producer acknowledgements (Issue #5).
- Lane workers publish visibility on append, so consumers can observe a lane-local
  prefix whose global sequences are not yet contiguously committed across lanes
  (Issue #5 / Milestone 4 territory, plus the reorder buffer in Issue #3).
- One committer per group+partition is assumed for offset files; the temp filename is
  not unique per writer.
- No retention/deletion, no segment index file, no compression, no encryption.
- Recovery and reader-open scan every record once at startup (headers and bodies are
  read to validate CRCs), streaming one record at a time.
