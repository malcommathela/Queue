# chronos-mq implementation roadmap

## Architecture baseline

The intended data path is:

```text
TCP clients
    |
    v
bounded ingress queue
    |
    v
single decode/dispatch authority
    |  assign global sequence IDs
    |  hash key -> stable execution lane
    v
lane-local SPSC queues
    |
    v
parallel lane workers -> lane-local append-only segments
    |
    v
bounded reorder buffer -> ordered retirement
    |
    v
committed visibility -> consumer group readers
```

The lane count and key-to-lane mapping must remain stable for a given partitioning configuration. Messages sharing a key must be routed to the same ordered execution lane.

## Milestone 1 — Real TCP ingress

Tracked by [Issue #1](https://github.com/malcommathela/Queue/issues/1).

Deliverables:
- Tokio TCP listener with concurrent connection handlers.
- Explicit length-prefixed binary protocol.
- Strict handling of clean EOF, truncated headers, truncated bodies, invalid lengths, and oversized frames.
- Bounded ingress queue and backpressure.
- Integration with the existing dispatcher; sequence assignment remains centralized.
- Loopback integration tests for fragmentation, coalescing, concurrency, shutdown, and backpressure.

Protocol v1:

| Field | Width | Encoding |
|---|---:|---|
| Frame length | 4 bytes | unsigned big-endian; counts all following frame bytes |
| Key length | 4 bytes | unsigned big-endian |
| Value length | 4 bytes | unsigned big-endian |
| Key | variable | opaque bytes |
| Value | variable | opaque bytes |

The frame length must equal 8 + key length + value length. Maximum frame and key sizes must be configurable or centrally defined and validated before allocation. Decide and test whether empty keys are permitted; do not silently assume.

Non-goals: consumer groups, segment rotation, and reorder-buffer replacement.

## Milestone 2 — Segmented storage and consumer groups

Deliverables:
- Segment abstraction with configurable rotation by size and/or age.
- Record format versioning and explicit byte order.
- CRC32 validation on read and recovery.
- Recovery that distinguishes torn tail writes from corruption in committed data.
- Consumer-group and partition identity.
- Durable committed offsets, with a documented delivery guarantee.
- Reader APIs that expose only records past the broker's ordered commit boundary.

Important distinction: producer sequence IDs, log offsets, and consumer committed offsets are different concepts. Do not conflate them. Consumer offsets are scoped to a group and partition.

## Milestone 3 — Fixed-capacity reorder buffer

Replace the hot-path `BTreeMap` with a preallocated ring/slot array only after defining the completion and retirement invariants.

Requirements:
- Each slot carries its sequence identity (or generation) and completion state.
- A completion is accepted only if its sequence maps to the expected live slot.
- The retirement cursor advances only over contiguous completed sequences.
- Admission is bounded by the outstanding sequence window; a slow lane must exert backpressure rather than allow unbounded accumulation.
- Handle duplicate, stale, missing, and out-of-window completions deterministically.
- No heap allocation per completion on the steady-state hot path.

Do not assume that modulo indexing alone prevents slot reuse races.

## Milestone 4 — Durability and production hardening

Before claiming production-grade durability, specify:
- What acknowledgement means.
- Whether acknowledgements happen after append, flush, or `sync_data`/equivalent.
- How group commit works.
- How recovery identifies the last globally committed sequence across lane files.
- What happens when a lane fails or a process crashes during writeback.
- Producer retry and duplicate-delivery semantics.

Additional hardening:
- Graceful shutdown and cancellation.
- Connection limits, idle timeouts, and admission control.
- Metrics for queue depth, lane lag, reorder-window occupancy, write latency, and commit latency.
- Fuzz/property tests for protocol and recovery parsers.
- Benchmarks for throughput, p50/p95/p99 latency, allocations, CPU use, and realistic payload distributions.

## Engineering workflow

- Inspect existing code before changing architecture.
- Keep changes scoped to one issue/milestone at a time.
- Add tests alongside implementation, including failure cases.
- Run formatting, tests, and Clippy before declaring completion.
- Use feature branches and focused commits; keep GitHub and the local working tree synchronized.
- Record measured results rather than making unsupported performance claims.
