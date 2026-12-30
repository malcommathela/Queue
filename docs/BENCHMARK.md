# Benchmark: chronos-mq vs NATS JetStream

Measured 2026-12-30 on the development machine (Windows, local SSD, release
builds, same host back-to-back). Both brokers are configured for the same
contract — **the producer ack is sent only after the record is durable on
disk** — with matched workload shape:

- 256-byte values, 64 distinct keys, single producer connection
- Waves of 100 in-flight publishes; per-record ack latency recorded
- 2,000 records per run

## Results

Measured in two sessions (background load on this host varies; treat any
single session's absolute NATS figures as ±3× noisy, chronos-mq's much less so):

| Metric | chronos-mq (per-record lane sync) | chronos-mq (batched lane syncs) | NATS JetStream (file storage) |
|---|---:|---:|---:|
| Throughput | ~3,200 rec/s | **~6,100 rec/s** | ~27,000–92,000 rec/s |
| p50 produce→ack | ~10–13 ms | ~7–10 ms | ~1.0–2.9 ms |
| p95 | ~31 ms | ~14–28 ms | ~1.2–5.3 ms |
| p99 | ~38–46 ms | ~21–38 ms | ~1.5–12 ms |

chronos-mq figures: `cargo bench --bench end_to_end_bench` (12 iterations,
2,000 records each, in-process TCP + `spawn_dispatcher_with_acks`).
NATS figures: `examples/nats_bench.rs` against `nats-server` v2.10.22 with
JetStream file storage; the publish ack (`PublishAckFuture`) resolves only
after the message is stored and fsynced.

```sh
# chronos-mq
cargo bench --bench end_to_end_bench

# NATS JetStream (standalone binary, no Docker needed)
nats-server -js -sd ./jsdata -p 4222
cargo run --release --example nats_bench -- --create-stream
```

## Why the gap — it's sync count, not CPU

chronos-mq performs **three durable syncs per record group** before acking:

1. per-record `sync_all` on the lane segment (each lane worker syncs before
   signalling completion),
2. commit-journal `sync_all` (batched, up to 64),
3. per-record `sync_all` on the dedup journal (protocol v2 path).

On Windows each `FlushFileBuffers` costs roughly a millisecond-plus, and the
per-record lane sync serializes records through the reorder window. JetStream
instead appends to one file with a single fsync per ack (and can batch
concurrently arriving publishes into one sync), so its ack latency tracks one
flush.

The workload above is deliberately fsync-bound for chronos-mq (wave-of-100
pipelining keeps at most ~100 records in flight, but each lane still syncs
per record). CPU costs (framing, hashing, CRC, channel hops) are not the
bottleneck at this scale — both brokers are orders of magnitude faster in
their non-durable modes.

## Optimization path (preserving the durability contract)

Done (this session): **batched lane syncs + batched dedup writes.**
Each lane worker now appends up to 64 queued records, performs one segment
`sync_all`, and only then publishes the batch's completions
(`run_lane` in `src/dispatcher.rs`); the v2 coordinator persists a whole
retirement batch of dedup mappings with one write+sync
(`DedupStore::record_batch`). Ordering is unchanged — append → sync →
complete → journal sync → dedup sync → ack — just amortized. Result above:
~3,200 → ~6,100 rec/s (≈1.9×), p95 ~31 ms → ~15–19 ms typical. The full
90-test suite passes unchanged, including the restart/dedup e2e tests.

Remaining gap vs JetStream (~5–15× in the same session): chronos-mq still
pays **three flushes per batch** (lane segment + commit journal + dedup
journal on the v2 path) and serializes retirements through a single
coordinator, while JetStream pays one flush per ack batch on one file.
Next steps if pursued: collapse the journal itself to `fdatasync`-only
metadata where safe, and/or piggyback dedup entries onto the commit journal
so one sync covers both. The bench above (`end_to_end_bench`) exercises the
v1-ack path (lane + journal syncs, no dedup file), so the v2 path's third
flush is not in these numbers.

## Caveats

- Single machine, single producer, local NVMe/Windows flush semantics;
  numbers will differ on Linux/ext4 or with different storage queues.
- NATS run used a real `nats-server` process over TCP; chronos-mq's bench
  runs the server in-process. The network hop is not the differentiator at
  these latencies (both are loopback).
- JetStream was run with default file-store settings (fsync per publish ack,
  single replica). chronos-mq also single-node. Neither measures replication.
- Do not compare against either broker's non-durable mode (fire-and-forget
  publish / v1 frames) — that changes the contract, not just the speed.
