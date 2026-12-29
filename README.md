# chronos-mq

A high-throughput, open-source message broker engine in Rust, exploring CPU-inspired superscalar pipelining and out-of-order execution.

## Design direction

The broker is organized as a staged execution pipeline:

1. **Ingress:** TCP connections decode bounded binary frames and submit messages through a bounded ingress queue.
2. **Decode and dispatch:** Validate records, assign global sequence IDs, and route messages by key to preserve per-key ordering.
3. **Parallel execution:** Independent worker lanes append records to lane-local segmented logs.
4. **Ordered retirement:** A bounded reorder buffer retires completed sequence IDs in order and defines the committed visibility boundary.
5. **Consumption:** Consumer groups read committed records and persist independent offsets.

The networking layer may use Tokio for connection management. The execution pipeline should retain explicit ownership and bounded queues; avoid introducing shared locks into the hot path without measurement.

## Current status

The initial repository is a project scaffold. The first implementation milestone is tracked in [Issue #1](https://github.com/malcommathela/Queue/issues/1).

See [docs/ROADMAP.md](docs/ROADMAP.md) for the staged implementation plan.

## Engineering principles

- Preserve per-key ordering while allowing independent keys to execute concurrently.
- Bound queues, frame sizes, memory use, and outstanding sequence windows.
- Define durability and acknowledgement semantics explicitly.
- Test protocol correctness, crash recovery, and concurrency—not only throughput.
- Benchmark end-to-end latency and throughput under realistic payload distributions.
