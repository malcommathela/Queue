<p align="center">
  <img src="assets/logo.png" width="220" alt="Qune logo">
</p>

<h1 align="center">Qune</h1>

<p align="center">
  <em>A high-throughput, open-source message broker engine in Rust, exploring CPU-inspired superscalar pipelining and out-of-order execution.</em>
</p>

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

Run the broker with `cargo run -- 127.0.0.1:7878 data` (address and data directory optional; `QUNE_MAX_CONNECTIONS` and `QUNE_IDLE_TIMEOUT_SECS` bound connections). Records retire through a bounded reorder buffer and a durable commit journal: a record becomes visible only after its lane segment and the journal entry are synced in global sequence order (see [docs/DURABILITY.md](docs/DURABILITY.md)). Protocol v2 over TCP adds durable producer acks with producer-identity dedup (a retry after an ambiguous disconnect resolves to the original global sequence) plus a consumer fetch/commit protocol; protocol v1 frames remain accepted fire-and-forget on the same listener. Phase 4 hardening (connection limits/idle timeouts, metrics, structured tracing, deterministic fuzz/stress tests, end-to-end benchmarks) is in [docs/HARDENING.md](docs/HARDENING.md); try `cargo run --example producer` and `cargo run --example consumer`.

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

## Protocol v2 (durable acks, dedup, fetch)

All integers are unsigned big-endian. Every frame: `opcode (1 byte) | body_len (4 bytes) | body`.

| Opcode | Direction | Body |
|---|---|---|
| `0x10` Produce | client → broker | `producer_id u16, producer_seq u64, key_len u16, value_len u32, key, value` |
| `0x11` ProduceAck | broker → client | `producer_id, producer_seq, global_sequence u64, status u8` (0 committed, 1 duplicate, 2 out-of-order, 3 error) |
| `0x20` Fetch | client → broker | `partition u32, from_offset u64, group_len u16, max_records u32, group` (`from_offset = u64::MAX` = group committed offset) |
| `0x21` FetchResponse | broker → client | `partition, next_offset u64, record_count u32`, then records (`sequence, offset, key_len, value_len, key, value`) |
| `0x30` CommitOffset | client → broker | `partition, offset u64, group_len u16, group` |
| `0x31` CommitAck | broker → client | `partition, committed u64, status u8` (0 ok, 1 rejected) |

A `ProduceAck` is sent only after the record's lane segment **and** the commit journal entry — which since Issue #15 also carries the producer dedup mapping in the same entry — are synced (one sync, atomic commit+dedup; `producer-dedup.journal` is legacy-compatible read fallback only). Retries of an already-committed `(producer_id, producer_seq)` return the original global sequence and store nothing; sequence gaps are rejected. Fetch never returns records beyond the durable watermark. See [docs/DURABILITY.md](docs/DURABILITY.md#protocol-v2-producer-dedup-over-tcp) for the full semantics, and `tests/end_to_end.rs` for a runnable TCP-level walkthrough. Reliable consumer delivery (session fencing, per-delivery ACK/NACK, bounded retries with backoff, durable dead-letter queue) builds on a durable consumer-state journal; see [docs/CONSUMER_RELIABILITY.md](docs/CONSUMER_RELIABILITY.md). Opt-in segment retention (byte/age/count policies, consumer-pinned crash-safe deletion via a per-partition retention manifest, disabled by default) is documented in [docs/RETENTION.md](docs/RETENTION.md). Single-node fault tolerance and health/readiness semantics are in [docs/FAULT_TOLERANCE.md](docs/FAULT_TOLERANCE.md) (with a design-only replication roadmap in [docs/REPLICATION.md](docs/REPLICATION.md)), and partitioning/ordering/single-node consumer-group rebalancing in [docs/PARTITIONING.md](docs/PARTITIONING.md).

## Engineering principles

- Preserve per-key ordering while allowing independent keys to execute concurrently.
- Bound queues, frame sizes, memory use, and outstanding sequence windows.
- Define durability and acknowledgement semantics explicitly.
- Test protocol correctness, crash recovery, and concurrency—not only throughput.
- Benchmark end-to-end latency and throughput under realistic payload distributions.
