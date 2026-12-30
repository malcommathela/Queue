# Benchmark: chronos-mq vs NATS JetStream

Measured 2026-12-30 on the development machine (Windows, local SSD, release
builds, same host back-to-back). Both brokers are configured for the same
contract — **the producer ack is sent only after the record is durable on
disk** — with matched workload shape:

- 256-byte values, 64 distinct keys, single producer connection
- Waves of 100 in-flight publishes; per-record ack latency recorded
- 2,000 records per run

## Results

| Metric | chronos-mq | NATS JetStream (file storage) | Ratio |
|---|---:|---:|---:|
| Throughput | ~3,200 rec/s | ~80,000–92,000 rec/s | ~1 : 26 |
| p50 produce→ack | ~10–13 ms | ~1.0 ms | ~11× |
| p95 | ~31 ms | ~1.2–1.6 ms | ~22× |
| p99 | ~38–46 ms | ~1.5–2.0 ms | ~22× |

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

1. **Batch lane syncs via group commit**: let a lane append several records,
   then one `sync_all`, then complete all of them (the coordinator already
   batches the journal sync — the lane side is the remaining per-record sync).
2. **Batch dedup journal writes** the same way: one sync per retirement batch
   instead of per record (the mapping is still durable before any ack in the
   batch leaves).
3. Re-run this comparison after each step; target parity class is
   "one flush per batch per file", matching JetStream's structure.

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
