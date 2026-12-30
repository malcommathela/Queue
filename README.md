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

Milestones 1–2 (Issues #1–#2) are implemented: a Tokio TCP ingress server with the protocol below feeding a single dispatcher that assigns global sequence IDs and routes by key hash to bounded lane queues. Each lane worker owns an append-only segmented log (versioned big-endian records with CRC32, size/age rotation, torn-tail recovery) and publishes appended offsets to a visibility watermark. Consumer groups read per partition behind that watermark with at-least-once delivery and independently persisted offsets. See [docs/STORAGE.md](docs/STORAGE.md) for formats and semantics, and [docs/ROADMAP.md](docs/ROADMAP.md) for later milestones.

Run the broker with `cargo run -- 127.0.0.1:7878 data` (address and data directory optional; `CHRONOS_MAX_CONNECTIONS` and `CHRONOS_IDLE_TIMEOUT_SECS` bound connections). Records retire through a bounded reorder buffer and a durable commit journal: a record becomes visible only after its lane segment and the journal entry are synced in global sequence order (see [docs/DURABILITY.md](docs/DURABILITY.md)). Pipeline-level producer acks (`spawn_dispatcher_with_acks`) fire only after that durable commit; the TCP wire protocol itself is still fire-and-forget. Phase 4 hardening (connection limits/idle timeouts, metrics, structured tracing, deterministic fuzz/stress tests, end-to-end benchmarks) is in [docs/HARDENING.md](docs/HARDENING.md); try `cargo run --example producer` and `cargo run --example consumer`.

## Protocol v1

All integers are unsigned big-endian.

| Field | Width | Encoding |
|---|---:|---|
| Frame length | 4 bytes | bytes following this field; must equal `8 + key_len + value_len` |
| Key length | 4 bytes | 1..=1024 by default |
| Value length | 4 bytes | may be 0 |
| Key | variable | opaque bytes |
| Value | variable | opaque bytes |

- Empty keys are rejected: keys define routing and per-key ordering identity, so they must be non-empty.
- `frame_length` must be at least 8 and at most 1 MiB by default, and is validated (with checked arithmetic) before any body allocation. `FrameLimits` centralizes both bounds.
- A clean EOF exactly between frames ends a connection normally; EOF inside a header or body rejects the partial frame and closes the connection.
- Decoded messages enter a bounded ingress channel (1024 by default); a full channel blocks connection handlers, applying backpressure instead of buffering without bound.
- Sequence assignment happens only in the single dispatcher task. Its key hash is stable for a given lane count, so one key always reaches one lane in submission order.

## Engineering principles

- Preserve per-key ordering while allowing independent keys to execute concurrently.
- Bound queues, frame sizes, memory use, and outstanding sequence windows.
- Define durability and acknowledgement semantics explicitly.
- Test protocol correctness, crash recovery, and concurrency—not only throughput.
- Benchmark end-to-end latency and throughput under realistic payload distributions.
