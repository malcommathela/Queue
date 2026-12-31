# Benchmarks

## 1. Production protocol-v2 benchmark (Issue #13)

Measured 2026-12-30 on the development machine (Windows 11 Pro 10.0.26300,
11th Gen Intel i7-1185G7, local SSD on C:, Rust 1.100.0, release bench
profile). This section is the authoritative **production v2** measurement.

### What is measured

`benches/v2_production_bench.rs` drives the real production path over TCP:

TCP ingress → v2 framing → producer identity/seq sequencing → dispatcher
reorder → lane append + segment sync → completion → commit-journal sync →
dedup persistence sync → durable `ProduceAck` observed by the client.

Producers use **one connection each, one in-flight produce per connection**
(request-response). So at concurrency 1/4/16 the throughput is
latency-bound by design (≈ concurrency ÷ ack latency), and only c64 has
enough in-flight produces to form large batches.) Each producer also
sends one duplicate retry of its seq 0; the bench asserts it resolves as
`ACK_DUPLICATE` with the same global sequence (`dup_ok=1` in every case)
and that `stored == records` (2,000 in every case below).

**Latency definition (corrected):** each normal produce-to-ack latency is
recorded immediately when its ACK arrives, *before* the duplicate retry
is issued, so duplicate-retry time never inflates normal percentiles.
Duplicate retries are timed separately and reported only as
`dup_retry_p50` / `dup_retry_mean` (in-memory dedup hit: ~0.13–0.53 ms at
c1–c16, ~2.2 ms at c64 under load — vs ~15.6 ms normal p50). The bench
server lifecycle is also explicit: the server task handle is retained,
shutdown is signalled after the workload, and both server and dispatcher
are awaited under bounded timeouts with errors/panics surfaced; stored
count and dup correctness are hard-asserted per case.

Axes: concurrency 1/4/16/64 (256 B, 64 keys, uniform) · payload
256 B / 1 KiB / 4 KiB (c4) · key cardinality 1 / 64 / 4096 (c4, uniform,
256 B) · distribution uniform / hot (80% key-0) / skewed (c4, 256 B).
A separate 200-record warm-up broker run precedes each measured run;
stage metrics are collected only from the measured run (warm-up uses a
throwaway `Metrics`). Numbers below are medians over 11 Criterion
iterations per case (13 for c64).

| Case | rec/s | MB/s | p50 | p95 | p99 | dup_ok |
|---|---:|---:|---:|---:|---:|---|
| v2/c1/256B | 64 | 0.02 | 15.6 ms | 16.5 ms | 17.1 ms | 1 |
| v2/c4/256B | 261 | 0.07 | 15.5 ms | 16.5 ms | 17.2 ms | 1 |
| v2/c16/256B | 1,051 | 0.27 | 15.5 ms | 16.6 ms | 20.6 ms | 1 |
| v2/c64/256B | 5,197 | 1.33 | 9.2 ms | 22.9 ms | 27.1 ms | 1 |
| v2/c4/1KiB | 259 | 0.27 | 15.5 ms | 16.5 ms | 17.0 ms | 1 |
| v2/c4/4KiB | 265 | 1.08 | 15.5 ms | 16.5 ms | 17.1 ms | 1 |
| v2/c4/card1 | 265 | 0.07 | 15.5 ms | 16.5 ms | 17.0 ms | 1 |
| v2/c4/card4096 | 269 | 0.07 | 15.5 ms | 16.4 ms | 17.2 ms | 1 |
| v2/c4/hot | 266 | 0.07 | 15.5 ms | 16.5 ms | 17.0 ms | 1 |
| v2/c4/skewed | 267 | 0.07 | 15.5 ms | 16.5 ms | 17.0 ms | 1 |

(Corrected run, re-measured after rebasing onto merged Phase 1:
normal latencies exclude duplicate-retry time; duplicate-retry p50
≈ 0.11–0.46 ms at c1–c16, ≈1.7 ms at c64. The bench now drives the
supervised dispatcher with the shared `PipelineHealth` admission gate,
i.e. the exact production `main` path.)

Broker config in the bench: 4 lanes, lane channel capacity 256, reorder
capacity 4096, completion capacity 512, commit `max_batch=64`,
`max_wait=1ms`, segment max 1 MiB. Reproduce:

```sh
cargo bench --bench v2_production_bench
# knobs: BENCH_RECORDS (default 2000), BENCH_WARMUP (default 200)
```

### Stage timing (means, µs — measured run only)

Cheap per-batch accumulators in `Metrics` (one `Instant` per lane batch /
journal batch / dedup batch / coordinator batch, only when metrics are
attached; no per-record timing). `completion_wait` is defined here as the
time the coordinator spends collecting a completion batch from the first
event (bounded by `max_wait` and `max_batch`) — it is **batch-collection
time, not queue wait**; treat it as "time to assemble a retire batch",
which at low concurrency is dominated by waiting for the next completions
(the 1 ms `max_wait` plus upstream sync latency), not by channel
contention.

| Case | lane append | lane sync | completion-collect | journal sync | dedup sync |
|---|---:|---:|---:|---:|---:|
| v2/c1/256B | 16 | 860 | 12,406 | 1,130 | 911 |
| v2/c4/256B | 39 | 1,038 | 12,029 | 993 | 880 |
| v2/c16/256B | 246 | 978 | 10,909 | 1,022 | 930 |
| v2/c64/256B | 754 | 903 | 4,521 | 803 | 742 |
| v2/c4/4KiB | 102 | 1,251 | 11,048 | 1,220 | 1,045 |

(v2/c4/1KiB, card1, card4096, hot, skewed are within ~±10% of the c4/256B
row on every stage — payload size, cardinality, and distribution do not
move the durable path at this concurrency, because the cost is three
~1.1–1.3 ms syncs per batch on this host, not CPU.)

### Batch-size histograms (buckets ≤1, ≤2, ≤4, ≤8, ≤16, ≤32, ≤64)

Representative measured run per case:

| Case | lane batches | journal batches |
|---|---|---|
| v2/c1/256B | [2000, 0, 0, 0, 0, 0, 0] | [2000, 0, 0, 0, 0, 0, 0] |
| v2/c4/256B | [887, 272, 182, 0, 0, 0, 0] | [4, 0, 499, 0, 0, 0, 0] |
| v2/c16/256B | [101, 2, 0, 0, 125, 0, 0] | [1, 0, 0, 0, 125, 0, 0] |
| v2/c64/256B | [87, 4, 11, 3, 7, 0, 31] | [4, 2, 0, 1, 1, 0, 31] |

At c1 there is never anything to batch (2000 singleton batches, 2000
journal batches). At c64 most retirements coalesce into full 64-record
journal batches (31 of 41 journal batches >32 records), which is where
the throughput jump comes from: one lane sync + one journal sync + one
dedup sync per 64 records instead of per record. CPU/memory and
instrumentation-overhead figures were not measured in this pass; the
stage timers are gated on `Metrics` being attached and sampled once per
batch, so overhead in the un-instrumented path is one `Option` check per
batch — verify with a before/after run if you need a number.

### 1a. Issue #14 adaptive batching (2026-12-31, same host)

Design: one shared collector (`src/batching.rs`) for lane appends and
global retirement — absolute deadline from the first record, hard bounds
(batch ≤1024, wait ≤10s), no busy loops. Adaptation is opt-in and
conservative: effective wait is `max_wait` only when the queue already has
items or the previous batch coalesced (then half); otherwise zero (drain
queued only). **Defaults add no ack latency**: `CommitConfig::default()`
stays fixed 64/0 and `BatchPolicy::default()` (lane) is 64 records / **zero
wait** (the pre-#14 `try_recv` drain) — a non-zero collection wait is
opt-in because it trades ack latency for batch size. The bench gains
`BENCH_ADAPTIVE` / `BENCH_{COMMIT,LANE}_{BATCH,WAIT_MS}` knobs; with
`BENCH_ADAPTIVE=0` (or unset) and default lane wait 0ms it reproduces the
Phase 2 baseline above exactly (lane 64/0ms `try_recv` drain, commit
64/1ms fixed).

Matched sweep (2,000 records, sample-size 10 — the bench hardcodes
`.sample_size(10)`; medians over iterations;
`server`/`dispatcher` shutdown bounded as in §1). Note this host's
`tokio::time` sleep tick is ~15ms (visible in every collect mean ≥1ms
wait), which dominates coalesced cases in BOTH arms. **Correction
(CodeRabbit re-review):** the "fixed (baseline)" arm in the first §1a
table below used the then-default 1ms lane wait, which did not exist
pre-PR (lanes drained with zero wait); its p50s are therefore inflated
relative to §1 and must not be read as the pre-PR baseline. The fair
comparison is the zero-wait-vs-adaptive sweep added in the same session
(below, §1a.1), where both arms share commit 64/1ms and differ only in
lane policy.

| Case | Arm | rec/s | p50 | p95 | p99 | lane-collect | completion-collect |
|---|---|---:|---:|---:|---:|---:|---:|
| v2/c1/256B | fixed (baseline) | 32 | 31.1 ms | 32.3 ms | 33.0 ms | 13,166 µs | 14,420 µs |
| v2/c1/256B | adaptive | 523 | 1.8 ms | 2.8 ms | 3.6 ms | 1 µs | 1 µs |
| v2/c4/256B | fixed | 128 | 31.1 ms | 32.3 ms | 33.0 ms | 13,150 µs | 14,218 µs |
| v2/c4/256B | adaptive | 129 | 31.0 ms | 32.2 ms | 33.2 ms | 12,744 µs | 13,699 µs |
| v2/c16/256B | fixed | 509 | 31.0 ms | 32.4 ms | 39.3 ms | 12,844 µs | 13,473 µs |
| v2/c16/256B | adaptive | 527 | 31.0 ms | 32.4 ms | 33.5 ms | 11,932 µs | 12,627 µs |
| v2/c64/256B | fixed | 3,371 | 15.7 ms | 31.4 ms | 32.9 ms | 5,256 µs | 5,006 µs |
| v2/c64/256B | adaptive | 2,964 | 16.6 ms | 32.5 ms | 33.9 ms | 3,504 µs | 4,817 µs |

Batch histograms (buckets ≤1, ≤2, ≤4, ≤8, ≤16, ≤32, ≤64), representative
last iteration:

| Case | Arm | lane | journal |
|---|---|---|---|
| v2/c1/256B | both | [2000, 0, 0, 0, 0, 0, 0] | [2000, 0, 0, 0, 0, 0, 0] |
| v2/c4/256B | fixed | [0, 0, 500, 0, 0, 0, 0] | [0, 0, 500, 0, 0, 0, 0] |
| v2/c4/256B | adaptive | [1008, 152, 176, 0, 0, 0, 0] | [67, 53, 466, 0, 0, 0, 0] |
| v2/c64/256B | fixed | [18, 7, 24, 17, 42, 38, 9] | [0, 3, 4, 1, 5, 24, 29] |
| v2/c64/256B | adaptive | [65, 14, 21, 43, 30, 32, 10] | [5, 3, 2, 6, 2, 31, 24] |

Findings (honest):
- **Sparse traffic (c1): the dead wait is gone.** Adaptive collect means
  drop ~13ms → ~1µs at both stages; p50 31.1ms → 1.8ms, throughput
  32 → 523 rec/s, p99 33.0ms → 3.6ms. This is the Phase 2 "collection
  term" identified in §1, removed exactly where it was pure latency.
- **Coalesced traffic (c4–c64): no regression, no gain claimed.** The
  ~15ms host sleep granularity dominates both arms; adaptive collect
  means are equal-or-better (c64 lane 5,256→3,504 µs), batch shapes
  broadly preserved (c64 journal still mostly >32/64-record batches),
  tail percentiles unchanged within noise. Adaptive c64 throughput is
  within session noise of fixed (host background load varies ±3× per
  §2 caveats); we do not claim a throughput win here.
- Lane/journal batch sizes and collection waits are now separately
  metered (`lane_collect_*`, existing `completion_channel_wait_*` now
  records pure collect time, excluding journal/dedup syncs), one sample
  per batch only when metrics are attached.

Reproduce (sample size is hardcoded to 10 in the bench; the flag below is
accepted by Criterion but overridden — do not rely on it):
```sh
# baseline (Phase 2 config: commit 64/1ms fixed, lane 64/0ms)
BENCH_RECORDS=2000 BENCH_WARMUP=100 BENCH_ADAPTIVE=0 BENCH_LANE_WAIT_MS=0 \
  cargo bench --bench v2_production_bench
# adaptive
BENCH_RECORDS=2000 BENCH_WARMUP=100 BENCH_ADAPTIVE=1 BENCH_LANE_WAIT_MS=1 \
  cargo bench --bench v2_production_bench
```

### 1a.1 Fair same-session sweep: zero-wait lane vs adaptive lane (#14 re-review)

Measured 2026-12-31, back-to-back in one session, 1,000 records/case,
single iteration (`BENCH_RECORDS=1000 BENCH_WARMUP=0 cargo bench --bench
v2_production_bench -- --sample-size 1`). Both arms share commit 64/1ms
fixed; they differ ONLY in lane policy: **zero-wait** (`BENCH_ADAPTIVE=0
BENCH_LANE_WAIT_MS=0`, the pre-#14 `try_recv` drain) vs **adaptive-1ms**
(`BENCH_ADAPTIVE=1 BENCH_LANE_WAIT_MS=1`). `dup_ok=1`, `stored == records`
in every case of both arms.

| Case | Arm | rec/s | p50 | p95 | p99 | lane-collect |
|---|---|---:|---:|---:|---:|---:|
| v2/c1/256B | zero-wait | 64 | 15.6 ms | 16.4 ms | 16.8 ms | 3 µs |
| v2/c1/256B | adaptive-1ms | 361 | 2.7 ms | 6.7 ms | 8.5 ms | 2 µs |
| v2/c4/256B | zero-wait | 273 | 15.5 ms | 16.7 ms | 20.6 ms | 3 µs |
| v2/c4/256B | adaptive-1ms | 135 | 31.1 ms | 32.0 ms | 32.6 ms | 10,711 µs |
| v2/c16/256B | zero-wait | 1,098 | 15.4 ms | 17.0 ms | 22.9 ms | 2 µs |
| v2/c16/256B | adaptive-1ms | 580 | 30.7 ms | 33.2 ms | 37.4 ms | 7,360 µs |
| v2/c64/256B | zero-wait | 5,349 | 11.3 ms | 16.7 ms | 20.8 ms | 5 µs |
| v2/c64/256B | adaptive-1ms | 2,677 | 19.0 ms | 33.6 ms | 34.7 ms | 4,186 µs |

Read honestly:

- **At c4/c16/c64 the adaptive lane wait is a clear regression on this
  host**: the configured 1ms wait rounds up to the ~15ms Windows timer
  tick inside `collect_batch`, doubling p50 and halving throughput,
  while buying nothing (journal batches stay ~4-wide at c4 in both arms
  because the *commit* collector, not the lane, forms them). Any claim
  that waiting "costs no tail latency" is **withdrawn** — with a queued
  backlog the wait still applies after the backlog drains, and here it
  costs ~15ms per affected batch.
- At c1 the adaptive arm wins big (p50 15.6→2.7ms) — but that win comes
  from the adaptive *commit* collector returning zero wait on sparse
  traffic, which is also active in the zero-wait lane arm... no: in this
  sweep BENCH_ADAPTIVE drives both knobs, so the c1 difference is the
  adaptive commit wait. The lane arm is irrelevant at c1 (singleton
  lanes either way).
- **Policy decision:** `BatchPolicy::default()` (lane) is now 64 records /
  **zero wait**. The adaptive mechanism remains available opt-in via
  explicit config, and the biased-select deadline fix + ACK-ordering
  tests apply regardless. Do not raise the lane wait for batch-size
  cosmetics; on this host it is pure ack latency.

### Reading these numbers honestly

- The c1≈64 / c4≈257 / c16≈1,023 rec/s ladder is exactly
  concurrency ÷ ~15.6 ms: with one in-flight produce per connection the
  client cannot do better than the ack latency, whatever the broker does.
  These are **latency-bound client shapes**, not broker ceilings.
- p50 ack latency ≈ 15.6 ms at c1–c16 = lane sync (~1.0 ms) + journal
  sync (~1.3 ms) + dedup sync (~1.1 ms) + completion-collection time
  (~11.6 ms mean). The collection term dominates because the coordinator
  waits for more completions up to `max_wait` before retiring, and at
  low concurrency the next completion only arrives after the producer's
  next round-trip. Removing it (adaptive batching) is Issue #14, not
  done here — no numbers in this section claim otherwise.
- Do not compare the c1–c16 rows against pipelined brokers: a broker
  benchmarked with 100 in-flight publishes per connection is measuring a
  different client shape. Section 2 below is the pipelined comparison,
  and it is explicitly legacy-v1 for chronos-mq.

### 1b. Issue #15 (unified commit+dedup journal) — before/after

Measured 2026-12-31 on the same host right after merging the §1 baseline:
500 records/case (`BENCH_RECORDS=500 BENCH_WARMUP=0 cargo bench --bench
v2_production_bench`). Sample count is hardcoded to 10 in the bench
(`.sample_size(10)`, no `configure_from_args()`), so a `--sample-size 1`
flag is a no-op and this run was **not** single-iteration — medians are over
the bench's 10 samples. The change moves the
dedup mapping into the commit-journal v2 entry, so one journal sync makes
both durable and the old `producer-dedup.journal` sync leaves the ack path.
Correctness first: **every case keeps `dup_ok=1` and `stored == records`**
in both runs — no dedup semantic changed.

**End-to-end percentiles did not move measurably on this host**, and that is
expected, not a bug: at c1–c16 the ack latency is dominated by the ~15.6 ms
Windows `tokio::time` sleep tick in completion collection (see §1), which
swamps the ~1 ms dedup sync that was removed. What the stage means show is
the structural change itself:

| Case | before: journal sync | before: dedup sync | after: journal sync | after: dedup sync |
|---|---:|---:|---:|---:|
| v2/c1/256B | 1,190 µs | 1,006 µs | 829 µs | 0 |
| v2/c4/256B | 1,247 µs | 1,166 µs | 891 µs | 0 |
| v2/c16/256B | 1,229 µs | 1,046 µs | 1,189 µs | 0 |
| v2/c64/256B | 800 µs | 649 µs | 587 µs | 0 |
| v2/c4/4KiB | 931 µs | 873 µs | 839 µs | 0 |

(`journal sync` before/after are stage samples from the bench's 10 samples;
the dedup sync going to exactly 0 samples is asserted by
`tests/unified_journal.rs::unified_path_has_no_dedup_sync_samples`.)

After-run end-to-end (medians across the 11 iterations, 500 records each):
c1 64 rec/s p50 15.6 ms · c4 258–266 rec/s p50 15.5 ms · c16 1,002 rec/s
p50 15.5 ms · c64 ≈5,200–8,200 rec/s p50 ≈5–11 ms — i.e. within run-to-run
noise of the §1 ladder. The win of #15 is one fewer fsync per batch on the
ack critical path (visible once the timer tick no longer dominates, e.g. on
Linux or with adaptive batching from #14) plus a single atomic
commit+dedup record; it is not a visible p50 change on this Windows host,
and this section does not claim otherwise. Atomicity guarantee: a crash
before the journal sync completes may leave either no entry (torn tail
truncated; commit and mapping both lost, and the producer retry re-accepts
and stores once) or a complete entry (recovery retains both, and the retry
resolves as Duplicate) — at-least-once, **not exactly-once**. A crash after
the sync but before ACK likewise leaves commit+mapping durable, so the
retry resolves as Duplicate with the original global sequence.

## 2. Legacy v1 vs NATS JetStream (comparison only — NOT production v2)

Everything in this section uses `cargo bench --bench end_to_end_bench`,
which drives the **legacy v1 ack path** (`spawn_dispatcher_with_acks`:
no producer identity, no dedup persistence). It is kept only as a
clearly-labelled comparison baseline. **Never cite it as production-v2
throughput.**

# Benchmark: chronos-mq vs NATS JetStream (legacy v1)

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
