# MQTT Will qualification

This is a correctness check and a single-host cost comparison, not a production
capacity estimate. The [release and cutover checklist](../plan/mqtt-testing.md)
still applies. No latency, throughput or storage budget was specified.

## Disconnect burst method

- One Linux VM (4 vCPUs, 16 GiB), loopback TCP. Each writer gets a separate
  broker, stream manager and two extent nodes, a fresh database on the same
  MySQL 8.4.13 instance, and its own `file://` object stores. Binary logging
  disabled, `innodb_flush_log_at_trx_commit=0` for disposable test data. This
  does not exercise production SQL durability or remote object-store latency.
- Compare the SQL writer at `a9dc843` against the KV writer with the **same**
  `a9dc843` stream manager and extent binaries. Rust 1.95.0, Cargo dev profile
  with debug information disabled, `CXXFLAGS=-O0`, `RUST_LOG=warn`. No CPU
  pinning, TLS or authentication. These are not optimized release builds.
- Broker ID 1, 500 ms heartbeat, 3 s TTL, MQTT max packet 16 MiB and retained
  messages enabled. Both sides use `[local_kv]` in create mode, range 17,
  table 1, storage class `s3`, replication factor 2, `max_in_flight=2`,
  `keepalive_ms=86400000`. The SQL writer already uses KV for retained values.
  Manager tick 500 ms, leadership lease 3 s, extent heartbeat 500 ms, flush
  interval 600 s. This is not a routed `[partition]` benchmark.
- A Python 3.12 asyncio driver subscribes a fresh QoS 0 observer to `burst/#`
  with Retain Handling 2 (no replay). Each publisher sends an MQTT 5 Clean
  Start CONNECT, keepalive 60 s, Session Expiry 120 s, QoS 0 Will on a unique
  `burst/<client-id>` topic. The payload is repeated `x` bytes, every other
  Will is retained, and Will Delay is the only Will property. No client or
  topic reuse across rounds. At most 16 simultaneous CONNECTs, closed-loop.
- Confirm every CONNACK and SQL Will row, then send all `DISCONNECT 0x04`
  packets concurrently. This is a synchronized intentional trigger, not a
  socket reset or broker crash. Check each payload and topic, count duplicates
  through 200 ms after drain, and poll this round's Will rows every 100 ms
  after EOF until all deliveries arrive and the count reaches zero (45 s
  timeout). Verify each session close time in SQL. Draining SQL work is not
  a full KV scan.
- Warm up each side with eight 1,024-byte, one-second-delay Wills. Then use
  five paired rounds per workload, reversing writer order on alternate rounds.
  Run only one writer under load at a time. First use 288 clients with
  1,024-byte payloads and one-second delay (more than a 256-row discovery
  page), then 64 clients with 50,000-byte payloads and zero delay. Do not
  attribute differences **between** workloads to any single variable.

## Reading the measurements

Latency triples are p50/p95/p99 in milliseconds: nearest rank within a round,
then the median of five rounds at each percentile. CONNECT starts after TCP
establishment and ends on CONNACK. Close is client write to EOF, not dispatch
or cleanup. Delivery lag is first subscriber arrival minus
`(disconnected_at_ms + 1000 × delay_secs)`, using each session's SQL close
time and the same host clock.
The KV dispatch counter instead measures the first `publish_ms` minus the
original due time, recorded after successful preparation. The SQL baseline
has no equivalent counter. Subscriber arrival is **not** first attempt.

Admission rate includes TCP setup. Completion rate divides the batch size by
time from first DISCONNECT write through observed drain, including delay and
polling overhead. Each rate and duration is the median of the five rounds.
Shard writes use the delta of `lake_ps_shard_writes_total` divided by jobs;
these are logical writes, not WAL bytes or physical I/O operations.

## Measurements at `e58937b`

All 1,760 measured Wills per writer arrived, with no observed duplicates
or remaining SQL Will rows. The broker fired counters agreed. The only
other test running was Paho on a different schema on the same MySQL
instance; its activity prevents attribution of global lock counters.

| Burst | Writer | CONNECT ms | Close ms | Delivery lag ms | Admitted/s | Drained/s |
|---|---|---:|---:|---:|---:|---:|
| 288 delayed | SQL | 11 / 46 / 90 | 47 / 80 / 81 | 585 / 927 / 959 | 983 | 139 |
| 288 delayed | KV | 24 / 111 / 163 | 55 / 97 / 98 | 784 / 1,295 / 1,342 | 382 | 110 |
| 64 immediate | SQL | 15 / 61 / 132 | 49 / 68 / 68 | 32 / 44 / 47 | 418 | 661 |
| 64 immediate | KV | 30 / 108 / 157 | 104 / 120 / 121 | 61 / 73 / 77 | 296 | 193 |

Median burst widths were 3.7/4.8 ms (SQL/KV) delayed and 0.76/0.78 ms
immediate. Median drain took 2,079/2,622 ms and 97/331 ms respectively.
The 100 ms polling interval matters especially for the short immediate
bursts. Delayed p95 delivery lag ranged from 741–1,012 ms on SQL and
1,252–1,358 ms on KV. Across all KV jobs, mean dispatch lag was 773 ms
delayed and 42 ms immediate. The immediate trials reported 64 claim
conflicts and 63 work retries, versus none delayed. Neither KV workload
reported uncertain routes, renewal losses or close retries.

**Interpretation, not a profile.** KV recorded 6.5 shard writes per Will
versus 0.5 on SQL in both workloads. This is consistent with six extra
durable operations (stage, claim, prepare, route checkpoint, done, delete)
plus the retained half of the workload. CONNECT now awaits reservation,
durable staging and activation. Delayed work also passes through promotion
and a ready sweep with four workers per state and 256-row pages. Those
round trips and bounded concurrency are plausible contributors to the
higher tail latencies. Immediate claim conflicts are consistent with the
fast path racing discovery, not evidence of duplicate delivery. The
measurements do not isolate any one cause.

## Fault coverage and outstanding gates

The MQTT integration suite on `e58937b` with the first-death regression
passed all 40 cases. It includes V5 retained No Local replay, blocked replay
of 2,050 records, denied and oversized Will CONNECTs, dead-owner takeover
after the original delay or session end, two concurrent activations, and a
retain-disabled non-controller draining a peer's retained Will plus 257
expired reservations. The death-time fixture models a committed replacement
and blocks orphan recovery until CONNECT; it does not kill a broker.

- **Local KV:** Interrupt after append but before `Routed` and observe the
  permitted duplicate, with publication time and retained intent preserved.
  Interrupt after `Done` and after KV deletion; retries remove the old job
  without another append or damage to the new session, even at reused epoch 1.
- **Routed KV:** Interrupt after `Routed`, put then delete a newer retained
  value, and transfer the Will range. Check one stream append and no retained
  resurrection. Also interrupt after retained commit and verify safe retry.
  The abandoned-stage cases cover both an empty reservation and a staged
  pair without activation.
- **Not demonstrated by these fixtures:** Real lost SQL commit replies or
  wire-level KV timeouts; process kill before CONNACK or while persisting
  a normal close; abrupt controller restart under load; range movement during
  stage or deletion; lease-renewal loss during a stalled append; partial
  stream fan-out; active-pair corruption and alerting end to end. Partition
  recovery tests and injected errors alone do not prove those combinations.
- **Not benchmarked:** Routed or multi-host traffic, hot ClientID reconnects,
  deliberately slow retained operations, recovery from a full outage, SQL
  bytes, receipt growth or peak queue memory. Rehearse coordinated drain and
  rollback separately before cutover.
