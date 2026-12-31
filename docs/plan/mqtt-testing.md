# Incorporate Eclipse Paho Interoperability & Rust Model-Based MQTT Testing

## Goal

Validate `components/protocol-mqtt` and `lake-broker` against both an independent third-party wire implementation ([`eclipse-paho/paho.mqtt.testing`](https://github.com/eclipse-paho/paho.mqtt.testing)) and a deterministic, seeded Rust Model-Based Testing (MBT) state-machine suite inspired by [Ian Craggs's "A Story of MQTT 5.0"](https://modelbasedtesting.co.uk/2018/04/09/a-story-of-mqtt-5-0/), wired into a dedicated `tests/mqtt_interop.rs` target and a separate `mqtt-interop` GitHub Actions CI job (keeping default `cargo test` fast and Python-free).

## Will qualification and cutover

This is a **fresh-schema, coordinated cutover**, not a rolling upgrade. See the
[zero-SQL MQTT metadata architecture](mqtt-metadata.md), [partition layout](partition-layer.md),
and [broker configuration](../../conf/lake-broker.toml) for the current writer. The
[qualification notes](../testing/mqtt-will-qualification.md) and
[3-host MQTT benchmarks](../testing/profiling-mqtt.md) cover measured costs and qualification gates.

### Test prerequisites

Use the repository Rust toolchain, `flatc` 25.2.10, Clang/libclang, Python 3 and an isolated
MySQL 8.4 database. Set `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PASSWORD` and
`MYSQL_DATABASE` in the environment. **The integration harness drops tables.** Give each
concurrent test process a separate disposable database with schema and data privileges.
Run from the repository root on a host with journal I/O support:

```sh
git submodule update --init tests/paho_mqtt_testing
cargo test --locked -p protocol-mqtt
cargo test --locked -p broker-kv -p partition-server
cargo test --locked --test mqtt
cargo test --locked --test mqtt_interop
cargo test --locked --test mqtt_interop -- --ignored --nocapture
```

Record the seed (`MQTT_MBT_SEED` for replay) on model failures. The historical counts below
describe earlier CI runs, not a pass for the new writer.

### Release gates

- Exercise both 3.1.1 and 5.0. A normal client DISCONNECT cancels; abnormal closure and
  nonzero v5 reasons including `0x04` trigger, subject to delay. The deadline is the earlier
  of Will Delay and session end. Only resuming the same session **before** that deadline can
  cancel. Clean Start, zero delay and session end release the old Will even on takeover.
  Check the old socket, subscriber and durable state. Denied, oversized or unsupported Wills
  must not displace an existing owner. Write authorization is checked at CONNECT.
- Run the local and split-range fixtures. Check QoS 0/1/2, property order, no-local, offline
  replay and Kafka-bound streams. Race activations, timers, expiry and competing dispatchers.
  Require one route per released generation in fault-free runs, none for cancellations, and
  no early publication. Reusing ClientID and epoch must not redirect an old cleanup.
- Interrupt staging, owner loss, routing, retained application and cleanup. Move an active
  range and restart without the original death event. Recheck subscriber packets and stream
  offsets: an uncertain append **before** the `Routed` checkpoint may duplicate, but retry
  **after** it must not append again. Message lifetime starts at first publication and cannot
  restart. Neither a later retained value nor a put/delete cycle may be undone.
- Require recovery to drain abandoned staging, overdue work, expired claims and cleanup
  across more than one page. Verify SQL and KV independently: no leaked pairs or session
  pointers after quiescence; corrupt active work must remain visible and alarmed. A failed
  scan or unavailable store is not evidence of absence. Never count retained guards or
  operation receipts as live Wills.
- Set latency, recovery-throughput and storage budgets **before** comparison. Use the same
  broker counts, payload sizes, retained ratios and offered load on the old and new writers.
  Report CONNECT/close p50/p95/p99, original deadline to first attempt, completions, backlog,
  memory, KV contention and KV writes/receipts. Include a disconnect burst, a hot ClientID,
  slow retained operations and a controller restart. Do not substitute subscriber arrival for
  first attempt. See [KV profiling](../testing/profiling-kv.md) and
  [MQTT profiling](../testing/profiling-mqtt.md).

### Operator checklist

1. Fence new admission. Drain connections and unfinished work **on the old binaries** with
   their controller still running. When upgrading from a legacy pre-M6 SQL schema, confirm on
   the primary that zero connected sessions and zero pending Wills remain before stopping old
   writers (if upgrading from a zero-SQL `NS 1..=6` cluster, verify via Prometheus that
   `lake_broker_mqtt_will_work == 0` and `lake_broker_mqtt_session_purge_backlog == 0`). Also
   reconcile pending QoS exchanges and persistent sessions. If any session, retained history
   or outstanding work must survive a reset, stop: preservation needs a separate procedure.

2. Stop all old writers. Bootstrap a fresh V1 schema (containing zero `broker_mqtt_*` tables)
   and fresh MQTT object storage; there is no SQL migration, backfill, or mixed-version
   SQL/mesh protocol. Upgrade **all** registry writers together, including Kafka-only and
   redirect-only brokers. V1 records the first confirmed owner loss in
   `broker_incarnation_death(broker_id, incarnation_id, died_at_ms)`, including incarnation
   replacement. Older writers can replace a broker without recording the death time. Do not
   reuse an old retained table without generation guards. `r` values and persistent `v` guards
   share a topic group; guard storage scales with distinct topics, including deleted topics.
3. Configure the mandatory PM-managed [`[partition]` runtime](../../components/broker-kv/README.md)
   on every broker (a single-broker setup uses a single-voter PM with the exact same distributed
   path). Verify matching cluster
   identity, durable bindings, RPC key distribution, `mqtt_retained_table_id`, and complete
   uninterrupted coverage of **all 6 namespaces `NS 1..=6`** (`covers_mqtt_objects`:
   `NS_NORMAL = 1`, `NS_SYSTEM = 2`, `NS_WILL = 3`, `NS_SESSION = 4`, `NS_SHARE_CURSOR = 5`,
   `NS_INDEX = 6`) on **every serving broker**. Even with `mqtt_retain_available = false`, a
   broker must finish retained Wills accepted by other brokers. Keep the same `[[tables]]` layout
   on restart. Configure `partition.concurrency >= 512` on brokers hosting `NS_SESSION` /
   `NS_INDEX` for bursty Will/session traffic. A redirect-only listener still runs the shared
   `[partition]` runtime but does not require an MQTT table; keep at least one MQTT broker serving
   with table coverage to run recovery.

   A serving MQTT controller checks work every 250 ms and owners every second. Other serving
   MQTT brokers with KV stagger work checks at one second and owner checks at two seconds,
   so a Kafka-only or redirect-only controller does not block recovery. Sweeps take up to
   256 rows per state and prompt dispatch on promotion. These are idle discovery intervals,
   **not** delivery deadlines; backlog, retry delays, fencing and storage latency add time.
   Exercise a non-serving controller and a backlog beyond a page before enabling traffic.
4. Before reopening admission, confirm startup refusal without KV, successful Will CONNECT,
   normal cancellation, abrupt close, delayed publication and cleanup. Inspect the broker
   Prometheus `/metrics` endpoint (`:9812/metrics`) rather than MySQL (there are zero
   `broker_mqtt_*` SQL tables):

   - `lake_broker_mqtt_will_work{state="staging|armed|waiting|ready|cleanup"}` — sampled KV
     `NS_INDEX` counts per state (`0` staging, `1` armed, `2` waiting, `3` ready, `4` cleanup;
     shared view across brokers, do not sum across pods).
   - `lake_broker_mqtt_session_purge_backlog`, `lake_broker_mqtt_session_corrupt_records_total`,
     `lake_broker_mqtt_session_epoch_mismatches_total`, `lake_broker_mqtt_session_unknown_outcomes_total`.

   While serving, monitor overdue age, retries, missing bodies, claim conflicts and cleanup
   backlog. A KV outage must reject new Will-bearing connections before takeover, not fall back
   to SQL. Investigate owner fencing and storage health before intervention. For an orphan,
   check the exact broker ID and incarnation: recovery uses the first confirmed death, not the
   time of a later sweep. Failure detection can lag a network break. A process lost before
   durably recording a normal DISCONNECT may leave an armed Will. Dispatch retries do not
   guarantee QoS 0 delivery.
5. Roll back binary, schema and matching object storage together only while fenced and
   drained. After accepting new work, drain it under the new writer first or forward-fix.
   Never delete an unresolved job to permit rollback.

### Ambiguous inbound QoS 2

If a retransmitted QoS 2 PUBLISH finds only a `Reserved` marker, the broker cannot
distinguish an append that lost its reply from an append that never happened. It
does **not** append again or send a successful PUBREC. MQTT 5 clients receive
DISCONNECT `0x80` (Unspecified error); MQTT 3.1.1 clients see the connection close.
This differs from MQTT 5 reusing an active packet identifier without DUP (`0x91`).

Pause the publisher's retry loop. Preserve the ClientID, packet identifier, session
epoch and application message ID. Inspect the `NS_SESSION` QoS 2 inbound marker
(`b"g" || gen || b"Q" || packet_id` in KV `NS_SESSION = 4`) and reconcile the
original publication externally against the destination stream and downstream
records **before** resetting the session. A zero offset or a reservation alone
does not establish absence. Do not delete the marker or blindly republish. Once
reconciled, coordinate Clean Start (3.1.1: Clean Session) with the client; it also
discards other session state. Account for any attached Will before the reset.

## Architecture Overview

```mermaid
flowchart TB
    subgraph ci [GitHub Actions: mqtt-interop job]
        CargoCmd["cargo test --locked --test mqtt_interop -- --ignored --nocapture"]
    end

    subgraph rustHarness [tests/mqtt_interop.rs]
        Cluster["In-process InteropCluster (StreamManager + 2 ExtentNodes + 1..2 LakeBrokers)"]
        PahoV311["paho_mqtt_v311_conformance"]
        PahoV5["paho_mqtt_v5_conformance"]
        RustMBT["rust_mbt_single_broker_v311_and_v5 / rust_mbt_multi_broker_cluster"]
    end

    subgraph runnerLayer [tests/mqtt_interop/]
        Runner["run_paho_interop.py"]
        MbtMod["mbt/ (mod, model, wire, fanout, session_steps, pubsub_steps)"]
    end

    subgraph pahoSubmodule [tests/paho_mqtt_testing/ (git submodule)]
        Client311["interoperability/client_test.py (11 tests)"]
        Client5["interoperability/client_test5.py (27 tests)"]
    end

    CargoCmd --> rustHarness
    PahoV311 -->|"spawns python3"| Runner
    PahoV5 -->|"spawns python3"| Runner
    Runner --> Client311
    Runner --> Client5
    Client311 -->|"TCP MQTT 3.1.1"| Cluster
    Client5 -->|"TCP MQTT 5.0"| Cluster
    RustMBT --> MbtMod
    MbtMod -->|"Seeded State Machine + WireClient"| Cluster
```

## Phase 1: Broker Conformance Adjustment

- **Fix `ServerKeepAlive` cap semantics** (`components/protocol-mqtt/src/session.rs`):
  - Previously `mqtt_server_keep_alive_secs` unconditionally overrode `connect.keep_alive`, which raised short client keep-alives (e.g., `2s` and `5s` in Paho's `test_will_message` and `test_keepalive`) up to `60s`.
  - Updated MQTT 5.0 `CONNECT` negotiation to treat `mqtt_server_keep_alive_secs` as an upper cap: override and emit `CONNACK.server_keep_alive = Some(cap)` when `connect.keep_alive == 0 || connect.keep_alive > cap`; otherwise preserve the client's shorter `connect.keep_alive` (`server_keep_alive = None`).
  - Updated `BrokerConfig::mqtt_server_keep_alive_secs` doc comment (`components/broker-core/src/config.rs`) and `tests/mqtt/spec_conformance.rs` (`policy-client` connects with `keep_alive: 120` -> capped to `45`, plus verifies a short `keep_alive: 10` is not raised).

## Phase 2: Eclipse Paho Interoperability Git Submodule & Python Runner

- **Add `eclipse-paho/paho.mqtt.testing` as a git submodule** at `tests/paho_mqtt_testing` (pinned at commit `fdab9d2b1ce125385135e5d9f282a0ad315268cc`, recorded in `.gitmodules`, initialized in CI via `actions/checkout@v7` with `submodules: true`):
  - Uses unmodified upstream `interoperability/client_test.py` (MQTT 3.1.1), `interoperability/client_test5.py` (MQTT 5.0), and `interoperability/mqtt/{clients,formats}/`.
- **Add thin Python driver** (`tests/mqtt_interop/run_paho_interop.py`):
  - Accepts `--host`, `--port`, `--suite {v311,v5,all}`, and optional `--test` without mutating upstream Paho submodule files.
  - Works around upstream quirks at runtime:
    - Explicitly registers `will_message_test` from `client_test.py` (which lacks a `test_` prefix upstream).
    - Initializes `client_test5.topic_prefix = "client_test5/"` and asserts `test_zero_length_clientid` returns `True`.
    - Subclasses `client_test5.Test.test_subscribe_failure` to accept OASIS MQTT 5.0 §3.9.3 `0x87` (`Not authorized`) alongside `0x80` (`Unspecified error`), keeping `lake-broker`'s spec-compliant `0x87` intact (v3.1.1 still asserts `0x80`).
    - Runtime monkey-patches `MQTTV5.Subacks.unpack` to work around an upstream Paho bug at `MQTTV5.py:1338` that left a v3.1.1 assertion allowing only `[0, 1, 2, 0x80]` instead of all valid MQTT 5.0 Table 3-8 SUBACK reason codes.
  - Prints per-test verbose output and exits non-zero on any failure.

## Phase 3: Dedicated Integration Test Target (`tests/mqtt_interop.rs`)

- Created `tests/mqtt_interop.rs` with `#[ignore]` + `#[serial]` tests so default `cargo test` stays fast and Python-free while `cargo clippy --workspace --all-targets` continues checking all test code:
  - **Shared `InteropCluster` harness**: Starts an in-process LakeStream cluster (`StreamManager` + 2 `ExtentNode`s with `default_storage_class = 1` Memory) and 1–2 `lake-broker` instances. For Paho conformance runs, configures:
    - `mqtt_default_receive_maximum: 20` (exercises `test_flow_control2` `0x93` rejection quickly instead of 65,536 QoS 2 packets)
    - `mqtt_max_packet_bytes: 16_384` (enables the server-side `0x95` branch in `test_maximum_packet_size`)
    - `mqtt_server_keep_alive_secs: Some(60)` (satisfies `test_server_keep_alive` while preserving short keep-alives)
    - `PahoNoSubscribeAuthorizer` permitting all MQTT operations except `Read` on exact filter `"test/nosubscribe"` (exercises `test_subscribe_failure` in v3.1.1 & v5.0 without blocking `#` or `+/+`)
  - **`paho_mqtt_v311_conformance`**: Invokes `python3 tests/mqtt_interop/run_paho_interop.py --suite v311` against the ephemeral TCP port and asserts exit status `0` (**11 / 11 tests** including `will_message_test`).
  - **`paho_mqtt_v5_conformance`**: Invokes `python3 tests/mqtt_interop/run_paho_interop.py --suite v5` against the ephemeral TCP port and asserts exit status `0` (**27 / 27 tests**).

## Phase 4: Rust Model-Based Testing (MBT) Suite (`tests/mqtt_interop/mbt/`)

Because upstream `paho.mqtt.testing`'s `interoperability/specifications/MQTTV5.py` is unfinished, implemented a deterministic, seeded Rust MBT state-machine suite organized into 6 focused modules under `tests/mqtt_interop/mbt/`:

- `tests/mqtt_interop/mbt/mod.rs`: `MbtHarness` state, weighted state-machine scheduler, clean session teardown, and suite entrypoints (`run_single_broker_suite`, `run_multi_broker_suite`).
- `tests/mqtt_interop/mbt/model.rs`: Constants (`TOPICS`, `FILTERS`, `CLIENT_IDS`), deterministic `SplitMix64` `Rng` (zero extra crate dependencies, overridable via `MQTT_MBT_SEED=<u64>`), independent OASIS §4.7 topic filter matcher (`parse_share`, `topic_matches` with `[MQTT-4.7.2-1]` `$`-isolation), reference model types (`ModelSub`, `ModelWill`, `RetainedEntry`, `ExpectedMsg`, `ModelSession`), and `match_non_shared`.
- `tests/mqtt_interop/mbt/wire.rs`: Raw TCP `WireClient` (with `pending` buffer for interleaved `PUBCOMP`/`PUBREL` packets), `LiveClient`, `ClientSlot`, and `recv_until_control`.
- `tests/mqtt_interop/mbt/fanout.rs`: `verify_publish_fanout` oracle validating retained store updates, non-shared delivery (merged max QoS, `no_local`, `retain_as_published`, `subscription_identifiers`, User Properties, Payload Format Indicator, Content Type), exactly-once `$share` group routing, offline persistent queuing, and zero stray deliveries.
- `tests/mqtt_interop/mbt/session_steps.rs`: `step_connect` (v3.1.1 & v5.0, persistent sessions, Wills, live same-ClientID takeovers verifying v5 `0x8E` and the old Will's delay/session-end rules, and offline QoS 1/2 replay), `step_disconnect` (`DisconnectClean` with optional v5 `session_expiry=0` override + Will suppression check, `DisconnectWithWill(0x04)`, `AbruptTcpDrop` + Will delivery), `step_ping`, and `step_negative_probe` (ephemeral v5 client exercising invalid Topic Alias `0`, client `PUBLISH` with `sub_id`, duplicate `CONNECT` -> asserts normative `DISCONNECT` reason code + Will delivery).
- `tests/mqtt_interop/mbt/pubsub_steps.rs`: `step_subscribe` (exact, `+`, `#`, `$share`, `no_local`, `retain_as_published`, `retain_handling` 0/1/2, `sub_id`, retained snapshot verification), `step_unsubscribe` (v5 `0x00`/`0x11`), and `step_publish` (QoS 0/1/2 handshakes, empty-payload retained deletion, v5 inbound Topic Alias binding & reuse).

**Test Cases:**
- `rust_mbt_single_broker_v311_and_v5`: 4 default seeds (`0xA11C_E001`, `0xB0B0_2026`, `0xCAFE_5005`, `0xD00D_3110`) × 60 steps against 1 broker.
- `rust_mbt_multi_broker_cluster`: 3 default seeds (`0xC105_7E01`, `0xC105_7E02`, `0xC105_7E03`) × 50 steps against a 2-broker cluster (cross-broker routing, retained sync, cross-node takeover, persistent reconnect across brokers).

## Phase 5: Uncovered Broker Bugs Fixed & CI Integration

### Real `protocol-mqtt` Bugs Uncovered and Fixed

1. **`ServerKeepAlive` cap semantics** (`components/protocol-mqtt/src/session.rs`, `components/broker-core/src/config.rs`, `tests/mqtt/spec_conformance.rs`): Capped keep-alive only when `connect.keep_alive == 0 || connect.keep_alive > cap` instead of raising shorter client keep-alives.
2. **OASIS MQTT 5.0 §4.8.2 overlapping non-shared + `$share` delivery drop** (`components/protocol-mqtt/src/session/handlers.rs`): Uncovered by `rust_mbt_multi_broker_cluster`. `send_outbound_delivery` checked/marked non-shared `state.delivered_offsets` even for `delivery.share_group.is_some()`, silently dropping `$share` deliveries when the same client held an overlapping non-shared subscription on the same stream, and `complete_outbound_ack` also advanced non-shared `broker_mqtt_cursor`. Fixed both so shared deliveries bypass non-shared `delivered_offsets` and only advance `broker_mqtt_share_cursor`.
3. **Same-broker takeover teardown race & ephemeral `session_present`** (`components/protocol-mqtt/src/sub_trie.rs`, `components/protocol-mqtt/src/session.rs`, `components/protocol-mqtt/src/store.rs`): Uncovered by `rust_mbt_multi_broker_cluster` (`seed=0xc1057e03`). Upgraded `LocalSubTrie` to track owning `session_epoch` per subscription filter and added `unsubscribe_all_for_epoch` on connection teardown so a kicked connection cannot erase subscriptions owned by a newer takeover epoch; updated `try_acquire_session_lease` so taking over a live `expiry_secs == 0` session sets `session_present = false` per MQTT 5.0 §3.1.4 / §3.2.2.2.

### CI & Verification

- Added parallel `mqtt-interop` job to `.github/workflows/rust.yml` using `actions/checkout@v7` with `submodules: true`, installing `flatc`, starting MySQL 8.4 (`lake_stream` DB), and executing `cargo test --locked --test mqtt_interop -- --ignored --nocapture`.
- Verified passing:
  - `cargo fmt --all -- --check` & `cargo clippy --locked --workspace --all-targets -- -D warnings`
  - `cargo test --locked -p protocol-mqtt` (6 / 6 passed)
  - `cargo test --locked --test mqtt` (19 / 19 passed)
  - `cargo test --locked --test mqtt_interop` (4 ignored, 0 failed, `0.00s`)
  - `cargo test --locked --test mqtt_interop -- --ignored --nocapture`:
    - `paho_mqtt_v311_conformance`: **11 / 11 passed**
    - `paho_mqtt_v5_conformance`: **27 / 27 passed**
    - `rust_mbt_single_broker_v311_and_v5`: **4 / 4 seeds passed** (240 steps)
    - `rust_mbt_multi_broker_cluster`: **3 / 3 seeds passed** (150 steps)

## Implementation Checklist

- [x] Update `mqtt_server_keep_alive_secs` in `components/protocol-mqtt/src/session.rs` to act as an upper cap and update `tests/mqtt/spec_conformance.rs`.
- [x] Add `eclipse-paho/paho.mqtt.testing` as a git submodule at `tests/paho_mqtt_testing` and add `tests/mqtt_interop/run_paho_interop.py`.
- [x] Create `tests/mqtt_interop.rs` harness running Paho v3.1.1 (11 tests) and v5.0 (27 tests) against an in-process `InteropCluster`.
- [x] Implement deterministic seeded Rust MBT state-machine suite in `tests/mqtt_interop/mbt/` covering MQTT 3.1.1 & 5.0 across single-broker and multi-broker topologies.
- [x] Run Paho interoperability and Rust MBT suites locally against `lake-broker` and fix any uncovered `protocol-mqtt` conformance bugs.
- [x] Add dedicated `mqtt-interop` job to `.github/workflows/rust.yml` and verify formatting, clippy, existing tests, and interop tests pass.
