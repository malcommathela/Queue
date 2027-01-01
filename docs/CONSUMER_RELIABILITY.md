# Consumer delivery, retry and dead-letter semantics

Issue #16 defines an at-least-once consumer reliability layer on top of the
existing producer journal. There is no exactly-once processing guarantee:
a consumer may perform an external side effect and crash before ACKing, so
the same record will be delivered again. Consumers must use idempotency or
transactional processing for external side effects.

## Architecture

`src/consumer_coordinator.rs` (`ConsumerCoordinator`) is the single
authority for consumer state transitions. TCP handlers never mutate offsets
or retry state directly; they call coordinator methods and encode the
results. The coordinator serializes every state transition for every
group/partition under one async mutex, so lock ordering is trivial and
concurrent commits cannot regress the committed offset.

For each `(group, partition)` the coordinator tracks separately:

- committed offset — the contiguous prefix of resolved records;
- next delivery position — the first offset never delivered;
- current session generation and whether a session is active;
- bounded in-flight deliveries (hard cap: `max_in_flight`);
- pending retries with attempt count and next-due time;
- out-of-order resolved offsets ahead of the committed position.

The committed offset only advances over records that were ACKed or
dead-lettered. An ACK for offset 2 arriving before offset 1 is remembered
in the resolved-ahead set and commits only when offset 1 resolves.

## Durable state

Consumer state lives in an append-only, CRC-protected journal,
`consumer-state.journal` in the storage root, next to the producer commit
journal. Entry kinds: session join (fencing), delivery, ACK, NACK/retry,
dead-letter resolution, legacy commit-through, compaction snapshots and a
monotonic delivery-id header. Every transition is written and synced
**before** it is applied in memory and before any response is sent, so a
successful ACK response always follows a durable journal sync.

Recovery replays the journal, truncates a torn final entry (crash during
append), and fails on a corrupt non-final entry. In-flight deliveries from
before a crash become retryable immediately for the next session. When the
journal exceeds `journal_compact_bytes` it is rewritten as snapshots plus
the delivery-id header (temp file, sync, rename, directory sync); a failed
compaction leaves the old journal intact because the entries are already
durable there.

Two compatibility rules on open:

- If a legacy per-group offset file (`offsets/<group>/<partition>.offset`)
  is ahead of the journal's committed offset, the legacy value wins. This
  migrates pre-#16 offset files written by `GroupReader` or the old commit
  path.
- Dead-letter entries already durable in the DLQ journal reconcile any
  missing dead-letter journal entry (see below).

Whenever the committed offset advances, the coordinator also mirrors it to
the legacy offset file (with unique temp names) so `GroupReader` and old
clients observe the same position. The coordinator journal remains
authoritative if that mirror fails.

## Sessions and fencing

A consumer joins a group/partition with `JoinGroup`, which durably
increments a per-group/partition generation and immediately fences the
previous session. Single-node policy: a new join always takes ownership;
there are no distributed leases. Every reliable fetch, ACK and NACK must
present the current generation. A fenced (stale) session is rejected with
status `2` (stale session) and cannot modify state. Joining and disconnect
release revoke in-flight deliveries, making them retryable by the new
session. Generations are persisted in the join journal entry, so a restart
cannot resurrect an old generation.

## Protocol

New opcodes on the existing v2 listener (all integers big-endian, same
1-byte opcode + 4-byte length framing):

| Opcode | Name | Direction |
| ------ | ---- | --------- |
| 0x40 | JoinGroup | client -> broker |
| 0x41 | JoinAck | broker -> client |
| 0x42 | ReliableFetch | client -> broker |
| 0x43 | ReliableFetchResponse | broker -> client |
| 0x44 | DeliveryAck | client -> broker |
| 0x45 | DeliveryAckResponse | broker -> client |
| 0x46 | DeliveryNack | client -> broker |
| 0x47 | DeliveryNackResponse | broker -> client |

- `JoinGroup`: `partition: u32 | group_len: u16 | group`.
  `JoinAck`: `partition: u32 | generation: u64 | committed: u64 | status: u8`.
- `ReliableFetch`: `partition: u32 | generation: u64 | max_records: u32 |
  group_len: u16 | group`.
  `ReliableFetchResponse`: `partition: u32 | generation: u64 | status: u8 |
  record_count: u32`, then per record `delivery_id: u64 | offset: u64 |
  producer_sequence: u64 | attempt: u32 | key_len: u16 | value_len: u32 |
  key | value`.
- `DeliveryAck`: `partition: u32 | generation: u64 | delivery_id: u64 |
  offset: u64 | group_len: u16 | group`.
  `DeliveryNack` additionally carries `reason_len: u16 | reason` (max 255
  bytes). Responses: `partition: u32 | committed: u64 | status: u8`.

Delivery statuses: `0` ok, `1` error, `2` stale session, `3` invalid
delivery (wrong/stale delivery id), `4` duplicate ACK, `5` dead-lettered
(NACK responses only). Malformed frames on the new opcodes get an
error-status response; the connection stays usable.

Delivery ids are broker-issued, unique and monotonic across restarts
(the next id is recovered from the journal). An ACK must name the exact
current delivery id for its offset; an offset alone never acknowledges a
record. After redelivery the old delivery id is invalid.

### Compatibility

Protocol v2 `Fetch` (0x20) and `CommitOffset` (0x30) are unchanged on the
wire. When a coordinator is configured (production `main`), committed
fetches read the coordinator's committed offset and legacy commits go
through `commit_through`, which applies the same regression/visibility
checks as before and journals the transition. When no coordinator is
configured, the previous direct offset-file behaviour is preserved.
Existing v2 clients therefore keep working; new clients opt into reliable
delivery via the 0x40–0x47 opcodes.

One compatibility boundary: once a group/partition has joined through the
reliable protocol (generation > 0, persisted), legacy `CommitOffset` for
that group/partition is rejected with the current committed offset. This
fail-closed rule prevents a legacy offset-only commit from skipping
unacknowledged reliable deliveries; legacy-only groups are unaffected.

Reliable fetch responses are bounded by the v2 frame limit
(`MAX_V2_BODY`): the coordinator selects deliveries whose encoded size
fits the budget before journaling any attempt. A single record that can
never fit the frame (encoded size over budget, or a key longer than the
protocol's u16 key length) is dead-lettered durably instead of being
delivered into a response the client would reject.

## Retries

- The attempt count for a delivery is journaled (synced) **before** the
  record is exposed, so a broker restart cannot reset the max-attempt
  policy.
- `ack_timeout`: a delivery not ACKed within the timeout expires. Expiry
  is evaluated lazily at the next fetch/ACK/NACK for that group/partition
  and via `expire_due`; there is no per-record timer task. An ACK arriving
  after expiry is rejected as invalid.
- NACK and expiry schedule the next attempt after an exponential backoff
  with deterministic jitter (hash of delivery id, offset and attempt):
  `min(max_retry_delay, initial_retry_delay * 2^(attempt-1))` plus jitter
  up to 25% of the base, capped at `max_retry_delay`.
- Bounded in-flight: a fetch returns at most
  `max_in_flight - currently_in_flight` records.
- A record in backoff never blocks other partitions, and within a
  partition later records continue to be delivered; the committed offset
  simply waits behind the unresolved record.
- Session loss/redelivery after a restart is immediately retryable for the
  new session.

Defaults: ack timeout 30 s, max attempts 5, initial retry delay 200 ms,
max retry delay 30 s, max in-flight per group/partition 256. In `main`
these are overridable via `QUNE_CONSUMER_ACK_TIMEOUT_MS` (legacy
`CHRONOS_`-prefixed names are accepted as aliases),
`QUNE_CONSUMER_MAX_ATTEMPTS`, `QUNE_CONSUMER_INITIAL_RETRY_DELAY_MS`,
`QUNE_CONSUMER_MAX_RETRY_DELAY_MS` and `QUNE_CONSUMER_MAX_IN_FLIGHT`.

## Dead-letter queue

When a delivery fails (NACK, timeout or session loss) and its attempt
count has reached `max_attempts`, the record is dead-lettered instead of
redelivered. DLQ entries are appended to a separate durable journal,
`dead-letter.journal` in the storage root, with its own retention
independent of segment retention, preserving original topic partition,
offset, producer sequence (stable message identity), key, value, attempt
count, failure reason and dead-letter timestamp.

Ordering and crash behaviour:

1. The DLQ entry is written and synced.
2. A dead-letter resolution entry is written and synced to the consumer
   journal.
3. Only then is the record marked resolved (committed may advance) and
   the NACK answered with status `5`.

If the DLQ write fails, the NACK is rejected with an error, a retry state
is journaled with the record immediately due, and the committed offset
does not move; the next fetch retries the dead-letter transition instead
of delivering past `max_attempts`. If the broker crashes between steps 1
and 2, recovery sees the DLQ entry, reconciles the resolution in memory
and the next compaction persists it; the DLQ append is keyed by
`(group, partition, offset)` so the record can never produce a duplicate
DLQ entry or be lost.

There is no DLQ consumption protocol in this change; entries are read via
`ConsumerCoordinator::dead_letters()` for in-process use and can be
inspected in the journal file.

## Metrics

`Metrics` gains consumer counters, also rendered in `prometheus()`:
delivered, ACKs, NACKs, redeliveries (attempt > 1), expired deliveries,
retry attempts scheduled, DLQ writes/failures, fencing failures, duplicate
ACKs, invalid deliveries, session joins, committed-offset advancement
(records) and a current in-flight gauge.

## Limitations

- Single-node only: one coordinator process owns the storage root; there
  is no multi-broker replication or distributed lease.
- One mutex serializes all consumer state transitions (including journal
  syncs). This keeps ordering trivially correct; consumer throughput is
  bounded by journal sync latency. Producer paths are unaffected.
- Expiry is lazy: a record whose consumer vanished is redelivered on the
  next fetch, join or explicit `expire_due`, not by a background timer.
- Attempt counts are consumed when a delivery is journaled, even if the
  fetch response is lost in transit. This is conservative: it bounds
  total deliveries per record under every crash interleaving.
- At-least-once only. Duplicates are expected whenever a consumer crashes
  after processing but before ACK, or an ACK response is lost after the
  journal sync.
