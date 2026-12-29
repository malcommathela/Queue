# chronos-mq implementation roadmap

## Architecture baseline

The data path is:

```text
TCP clients
    |
bounded ingress queue
    |
single sequence/dispatch authority
    |
stable key -> lane mapping
    |
bounded lane queues -> lane-owned segment writers
    |
completion publication
    |
bounded ordered retirement / durable commit coordinator
    |
committed visibility watermark
    |
consumer-group readers -> independently persisted offsets
```

The lane count and key-to-lane mapping must remain stable for a given storage/partitioning configuration. Messages sharing a key must be routed to the same ordered execution lane.

The current implementation uses Tokio bounded MPSC queues and async lane workers. It does not yet implement the originally proposed SPSC queues or CPU pinning. Treat those as measured optimization candidates, not assumptions.

## Milestone 1 — TCP ingress (complete)

Tracked by [Issue #1](https://github.com/malcommathela/Queue/issues/1).

Merged in PR #4. Protocol v1 is length-prefixed, big-endian, with bounded frame/key sizes, clean-EOF/truncation handling, a bounded ingress queue, and centralized sequence assignment. Lane workers are currently in-memory only; no durable producer acknowledgement exists.

## Milestone 2 — Segmented storage and consumer groups

Tracked by [Issue #2](https://github.com/malcommathela/Queue/issues/2).

Deliverables:
- Versioned on-disk record format with explicit endianness and CRC32.
- Segment creation, append, configurable size/age rotation, sequential reads, and metadata/index strategy.
- Recovery that distinguishes a torn uncommitted tail from corruption in committed data.
- Stable segment naming, retention policy, and partition/lane identity.
- Consumer groups with offsets scoped by group and partition.
- Durable offset persistence and explicit at-least-once delivery/replay semantics.
- Reader API gated by a committed-visibility abstraction; readers must not expose uncommitted records.

Keep producer sequence IDs, physical log positions, and consumer committed offsets distinct. This milestone establishes the storage and consumer APIs; cross-lane durable visibility is finalized in Milestone 4.

## Milestone 3 — Fixed-capacity reorder buffer

Tracked by [Issue #3](https://github.com/malcommathela/Queue/issues/3).

Deliverables:
- Preallocated bounded slot array with exact sequence/generation identity.
- Completion accepted only for the expected live slot.
- Retirement advances only over contiguous completed sequences.
- Admission bounded by the outstanding sequence window; slow lanes apply backpressure.
- Deterministic duplicate, stale, missing, and out-of-window behavior.
- Explicit synchronization/memory-ordering model and sequence-boundary handling.
- No per-completion heap allocation on the steady-state path.
- Benchmark against the current implementation before claiming improvement.

Do not assume modulo indexing alone prevents stale completion/slot-reuse races.

## Milestone 4 — Durable ordered commit and producer acknowledgements

Tracked by [Issue #5](https://github.com/malcommathela/Queue/issues/5).

Default contract:
- Producer acknowledgement means the record is part of the globally ordered durable commit.
- Use group commit to amortize sync cost, with a documented configurable policy.
- Append or userspace flush alone is not a durable acknowledgement.
- Consumers see only records at or below the recovered durable global watermark.
- Consumer delivery is at-least-once. An ambiguous producer disconnect/retry can create duplicates; do not claim exactly-once without producer identity and deduplication.

Deliverables:
- Crash-consistent commit journal/manifest or equivalent protocol spanning lane-local segments.
- Durable mapping from global sequence IDs to lane records/physical positions.
- Defined ordering for lane writes, syncs, commit metadata, acknowledgement, and recovery.
- Recovery of the highest contiguous globally committed sequence.
- Fault-injection tests for crashes at every commit stage and for partial/corrupt metadata.
- Async-safe disk I/O; do not block Tokio runtime threads with synchronous fsync calls.

Document filesystem and hardware assumptions behind the durability guarantee.

## Milestone 5 — Production hardening and performance baselines

Tracked by [Issue #6](https://github.com/malcommathela/Queue/issues/6).

Deliverables:
- Graceful shutdown/cancellation across ingress, dispatcher, lanes, storage, commit coordinator, and consumers.
- Connection limits, idle/read timeouts, admission control, bounded memory, and explicit overload behavior.
- Metrics for queue depths, lane lag, storage write/sync latency, reorder occupancy, commit latency, consumer lag, and rejected frames.
- Structured tracing without payload leakage.
- Property/fuzz tests for protocol, record, segment recovery, and commit metadata parsing.
- Stress/fault tests for slow lanes/disks, concurrent producers, consumer restarts, and shutdown under load.
- Reproducible benchmarks for throughput, p50/p95/p99 latency, allocations, CPU, and memory using documented payload/key distributions.
- Compare queue/worker alternatives only under equivalent correctness and durability settings.
- Update README, protocol/storage docs, operations guide, and benchmark methodology.

## End-to-end acceptance

Do not call the broker complete until:
- Formatting, all tests, and Clippy with warnings denied pass.
- Recovery and fault-injection tests demonstrate the documented durability contract.
- Resource bounds and overload behavior are exercised.
- Consumer replay/offset semantics are verified across restart.
- Benchmarks report the machine, configuration, workload, and methodology; no unsupported performance claims.
- A clean checkout can build, run, and execute the documented producer/consumer examples.

## Engineering workflow

- Inspect the current implementation and tests before changing architecture.
- Keep each milestone/issue in a focused PR, but preserve end-to-end compatibility between them.
- Add tests with each change, including failure paths.
- Use feature branches and focused commits; keep GitHub and the local working tree synchronized.
- Do not merge a PR until its tests and review findings are resolved.
