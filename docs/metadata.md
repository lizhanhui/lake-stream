# Unified Metadata on OceanBase

> **Implementation status:** `tikv-client` and `components/kv-store` have been removed. All `lake-broker` and MQTT persistent metadata (`broker_sub_route` and `broker_mqtt_*` tables with `VARBINARY` keys, `ON DELETE CASCADE` session FKs, and native `LONGBLOB` payloads) now live directly in the unified MySQL / OceanBase schema (`components/broker-core/migrations/V1__broker_initial_schema.sql`) via `MqttStateStore` (see [docs/plan/mqtt-metadata.md](plan/mqtt-metadata.md)).

This document evaluates how **OceanBase Database (MySQL-compatible mode)** unifies LakeStream's metadata tier onto a single operational engine:

- **MySQL**, currently used by `StreamManager` and `lake-broker` for relational catalog state.
- **TiKV** (behind `KvStore`), currently used by `lake-broker` for MQTT long-lived, point-mutated state.

Extent logs and S3 cold objects remain exclusively on `ExtentNode` and S3. OceanBase is a metadata store only.

**Recommendation.** Standardize on **OceanBase >= 4.3.3** (4.3.5 LTS or 4.6.0+). Deploy on a **single standalone host** for development, edge, and small clusters, and scale smoothly into a **distributed multi-AZ Paxos cluster with two isolated tenants** (`lake_metadata` for `StreamManager` + `lake-broker` catalogs, `lake_mqtt` for `mqtt_kv` behind `KvStore`) when MQTT long-lived sessions, retained messages, wills, and cursors grow to large scale. Keep the existing `32 KiB` inline / `64 KiB` chunked payload helpers in `components/kv-store/src/chunk.rs`, and implement `SqlKvStore` using a **versioned optimistic-CAS schema `(k, v, ver)`** so `KvTransaction` conflict semantics hold identically under OceanBase `READ COMMITTED` and MySQL 8 `REPEATABLE READ`.

OceanBase is a direct wire-protocol replacement for the two MySQL schemas, and fits MQTT long-lived state cleanly because LakeStream already batches hot metadata writes (`5 ms` subscription-route checkpoints, cursor flushes every `64` ACKs or `100 ms`) while routing high-rate message appends directly to `ExtentNode` streams. A dedicated TiKV cluster remains an optional backend behind the `tikv` feature if a future workload requires unbatched sub-millisecond point writes on every MQTT message.

---

## 1. What Metadata Exists Today

| System | Store | Hot Operations | Payload Size & Limits |
|---|---|---|---|
| **StreamManager** | MySQL via `sqlx` 0.9 + Refinery (`mysql_async` 0.37) | `SELECT ... FOR UPDATE` on `stream`, `extent`, `node`, `stream_sequence` during seal, epoch bump, and node revival; DB leader lease in `stream_manager_leadership`; `node_metrics` heartbeats; `GET_LOCK('lake_stream_migrate', 30)` around migrations. | Small rows. `stream.producer_state` is `MEDIUMBLOB`. |
| **LakeBroker Catalog** | Same MySQL, isolated migration table `broker_schema_history` & lock `GET_LOCK('lake_broker_migrate', 30)` | Topic & partition CRUD, `broker_binding` (`is_default`, `mqtt_partition_strategy`), `broker_producer_id_block` (idempotent producer ID blocks), consumer group membership & committed offsets. ATG cold path locks `broker_atg_node` with `SELECT ... FOR UPDATE` first (falling back to autocommit `INSERT IGNORE` outside the locking tx only when the parent node is absent) with bounded deadlock retries (`1213`/`1205`/`40001`), then updates `broker_atg_branch` (`atg_epoch` `AUTO_INCREMENT`) and `broker_atg_stream`. | Small rows. Group `subscription_meta` / `assignment` are `MEDIUMBLOB` (tested > 100 KiB). ATG `segment` is `VARBINARY(512)`. |
| **MQTT Long-Lived State** | `KvStore`: `MemoryKvStore` (dev/CI), `TikvStore` (production) | Point `get`/`put`/`delete`, atomic `write_batch`, ordered `scan_prefix` & `scan_range`, multi-key MVCC transactions with `KvError::Conflict` retry. Stores session leases (`sess/lease`), broker index (`sess/by_broker`), durable subs (`sess/sub`), cursors (`sess/cur`), per-filter ATG floors (`sess/fmin`), QoS 1/2 inflight (`sess/inflight`, `sess/qos2_in`), retained messages & chunks (`ret/norm`, `ret/dollar`, `ret/chunk`), wills & chunks (`will/data`, `will/chunk`, `will/due`), session expiry (`sess/exp`), `$share` cursors (`share/`), and `route/broker` checkpoints. | Payloads `<= 32 KiB` (`DEFAULT_INLINE_THRESHOLD`) stay inline; payloads `> 32 KiB` (up to MQTT max `256 MiB`) are split into `64 KiB` chunks (`CHUNK_SIZE`, `64` chunks per batch). |

Steady-state Kafka `Produce`/`Fetch` and MQTT `PUBLISH`/tailing write to LakeStream `ExtentNode`s, not the metadata store. Metadata is touched on connect, subscribe, coalesced cursor flush, retained update, will fire, ATG cold miss, topic/binding admin, and extent seal.

Clients are `sqlx` 0.9 (`mysql`) and `mysql_async` 0.37. Both `StreamManager`'s `MetadataStore::connect` and `lake-broker`'s `BrokerMetadataStore::connect` enforce `charset=utf8mb4` on `MySqlConnectOptions` (otherwise binary collations return `VARCHAR` as `VARBINARY`, which `sqlx` refuses to decode into `String`) and cap `statement_cache_capacity(32)` (with `.persistent(false)` on dynamic `QueryBuilder` SQL) so per-connection prepared statements stay strictly below OceanBase's default `open_cursors = 50` per session without triggering `ERROR 5930: maximum open cursors exceeded`. Both `StreamManagerConfig::mysql_url()` and `BrokerConfig::mysql_url()` percent-encode usernames so OceanBase tenant logins (`root@tenant` -> `root%40tenant`) parse cleanly.

---

## 2. Why OceanBase: Single-Host Simplicity to Distributed Scale-Out

Today, operating LakeStream with full Kafka + MQTT support requires running and monitoring **two** separate stateful metadata clusters: MySQL (for `StreamManager` and `lake-broker` catalogs) plus TiKV + PD (for MQTT long-lived state).

The core architectural reason to unify onto **OceanBase (MySQL-compatible mode)** is its **continuous single-host-to-distributed scaling path on one engine and one wire protocol**:

```mermaid
flowchart LR
    subgraph stage1 [Stage 1: Single Host]
        OB1["Standalone OBServer (lake_metadata + lake_mqtt)"]
    end
    subgraph stage2 [Stage 2: 3-Node HA Paxos]
        OB3A["OBServer AZ1"]
        OB3B["OBServer AZ2"]
        OB3C["OBServer AZ3"]
    end
    subgraph stage3 [Stage 3: Distributed IoT Scale-Out]
        MetaT["lake_metadata Tenant (StreamManager + Broker Catalog)"]
        MqttT["lake_mqtt Tenant (Range-Partitioned mqtt_kv across N OBServers)"]
    end
    stage1 -->|"Add 2 nodes + Paxos HA"| stage2
    stage2 -->|"Scale lake_mqtt units + range partitions"| stage3
```

- **Stage 1 — Single Host (Edge & Small Deployments):** Deploy a single standalone `oceanbase-ce` container/node (`MODE=slim` or standard standalone on a single server) hosting both relational catalogs and `mqtt_kv`. Operators manage **one** database process, one backup pipeline, and zero TiKV/PD cluster overhead. During active local development and CI, **MySQL 8.4** can be used as a fast-booting drop-in metadata store because LakeStream keeps DDL portable and preserves OceanBase connector safeguards.
- **Stage 2 — 3-Node HA Paxos Cluster:** Add two OBServer nodes across availability zones to gain built-in Paxos consensus (`RPO = 0`, automatic leader failover) without external MySQL HA tooling (MHA/Orchestrator) or a separate Raft KV cluster. Separate `lake_metadata` and `lake_mqtt` tenants isolate extent-seal / ATG transaction latency from MQTT LSM-tree compaction.
- **Stage 3 — Distributed IoT Scale-Out (Large Bulk of MQTT Long-Lived Sessions & Messages):** When IoT fleets grow to millions of long-lived persistent MQTT sessions, offline cursors, retained trees, and large chunked wills, scale `lake_mqtt` horizontally across additional OBServer nodes using range-partitioned `mqtt_kv` tables — with **zero changes** to `lake-broker`, `StreamManager`, or client wire protocols.

---

## 3. Fit by Workload

### 3.1 StreamManager

Schema: [`components/stream-manager/migrations/V1__initial_schema.sql`](../components/stream-manager/migrations/V1__initial_schema.sql).

All statements `StreamManager` relies on are supported in OceanBase MySQL mode (`>= 4.3.3`):

- `SELECT ... FOR UPDATE`, including lock-wait timeout `1205` (`NOWAIT` and `SKIP LOCKED` exist in 4.6.0). Seal and node revival already acquire row locks in deterministic order (`stream` before `extent`).
- `GET_LOCK` / `RELEASE_LOCK`: supported in **4.3.3+** (absent in 4.2.2, which cannot run `MetadataStore::migrate`). Session-scoped and held across Refinery migrations cleanly.
- `AUTO_INCREMENT`, `INSERT ... ON DUPLICATE KEY UPDATE`, `DATETIME(3)`, `MEDIUMBLOB`, and `stream_manager_leadership` DB lease updates.

`stream.producer_state` stays `MEDIUMBLOB` (up to `16,777,215` bytes; `VARBINARY` caps at `1 MiB` and OceanBase's in-row cap is `1.5 MiB`).

### 3.2 LakeBroker Catalog

Schema: [`components/broker-core/migrations/V1__broker_initial_schema.sql`](../components/broker-core/migrations/V1__broker_initial_schema.sql).

Same SQL surface as `StreamManager`, plus three specifics:

- **`broker_atg_branch.atg_epoch` monotonicity (`default_auto_increment_mode = 'order'`):** `atg_epoch` is `BIGINT UNSIGNED AUTO_INCREMENT` and serves as the ATG snapshot watermark (`AtgAdvance { min_epoch }`, `reload_if_behind`). OceanBase 4.x defaults `default_auto_increment_mode` to **`order`** (leader-allocated, monotonically increasing; gaps across leader switches are harmless). Keep standard MySQL DDL in `V1__broker_initial_schema.sql` (do **not** embed OceanBase-only `AUTO_INCREMENT_MODE = 'ORDER'` table options that break MySQL 8) and enforce `default_auto_increment_mode = 'order'` at the `lake_metadata` tenant level. Never switch `lake_metadata` to `noorder`.
- **ATG locking & `READ COMMITTED` default isolation:** OceanBase defaults `tx_isolation` to `READ-COMMITTED` (vs. MySQL 8's `REPEATABLE-READ`). In `components/broker-core/src/atg.rs` (hardened in commit `8941181`), `step_level_tx` acquires `SELECT ... FOR UPDATE` on `broker_atg_node` as its very first statement (avoiding `S -> X` lock-upgrade deadlocks), reads `broker_atg_branch` afterward, and retries transient `1213`/`1205`/`40001` lock errors. Under `READ COMMITTED`, the post-lock `SELECT` on `broker_atg_branch` is guaranteed to see the immediately preceding lock holder's committed branches.
- **Unique prefix index & `BINARY(16)` keys:** `broker_binding` uses `UNIQUE KEY uq_binding (topic_filter(255), destination_type, destination_id)` and `broker_topic` / `broker_partition` / `broker_committed_offset` use `BINARY(16)` UUIDs; validate prefix unique index behavior on OceanBase 4.3.3+ during migration smoke tests.

### 3.3 MQTT Long-Lived State (`SqlKvStore` over `mqtt_kv`)

Interface: [`components/kv-store/src/lib.rs`](../components/kv-store/src/lib.rs). Key layout: [`components/protocol-mqtt/src/keys.rs`](../components/protocol-mqtt/src/keys.rs). Chunking: [`components/kv-store/src/chunk.rs`](../components/kv-store/src/chunk.rs).

#### Why Naive Pessimistic SQL Transactions Fail Under `READ COMMITTED`

`acquire_session_lease` in [`components/protocol-mqtt/src/session/lifecycle.rs`](../components/protocol-mqtt/src/session/lifecycle.rs) reads `sess/lease/{client_id}` inside `begin_txn()`. For a **brand-new** `client_id`, the row does not exist yet:

- Under OceanBase `READ COMMITTED`, `SELECT ... FOR UPDATE` on a **non-existent** row acquires **no gap lock**.
- If `SqlKvTransaction::put` issued `INSERT ... ON DUPLICATE KEY UPDATE`, two concurrent first-time `CONNECT`s for the same `client_id` on different brokers would both observe `None`, both choose `session_epoch = 1`, and the second transaction would silently overwrite the first instead of returning `KvError::Conflict` — causing a **split-brain session lease**!

#### Split-Brain-Safe Versioned CAS Schema & Commit Protocol

Add a monotonic `ver` column to `mqtt_kv`:

```sql
CREATE TABLE mqtt_kv (
    k   VARBINARY(16000) NOT NULL,
    v   MEDIUMBLOB NOT NULL,
    ver BIGINT UNSIGNED NOT NULL DEFAULT 1,
    PRIMARY KEY (k)
);
```

- **Why `MEDIUMBLOB` + existing `32 KiB` inline / `64 KiB` chunks:** `chunk.rs` already splits every payload `> 32 KiB` into `64 KiB` chunks (`CHUNKS_PER_BATCH = 64`), so no single `mqtt_kv` row ever exceeds `~68 KiB` (never `256 MiB`). `MEDIUMBLOB` is 100% portable between MySQL 8 and OceanBase 4.3.3+, and tuning OceanBase's `ob_default_lob_inrow_threshold` to `65536` keeps all `<= 64 KiB` chunks in-row without auxiliary LOB scan overhead.
- **Why `VARBINARY(16000)`:** Safely stays under OceanBase's `16 KB` primary key ceiling (including internal PK encoding overhead). `SqlKvStore` must validate `key.len() <= 16_000` at the boundary and return `KvError::InvalidArgument` (MQTT topic names can be up to `65,535` bytes, and `ret/norm/{topic}` embeds the topic).
- **Ordered prefix & range scans:** `WHERE k >= ? AND k < ? ORDER BY k LIMIT ?` (omitting `k < ?` when `end_key` is empty or `prefix_end_key` returns `None`) preserves exact lexicographic byte order.
- **Range partitioning (Stage 3 scale-out):** Never use hash partitioning (it scatters prefix scans across partitions). Because [`MqttKeyspace`](../components/protocol-mqtt/src/keys.rs) prefixes every key with `/{cluster_id}\0`, range-partition bounds must include `/{cluster_id}\0` (e.g., `/{cluster_id}\0ret/`, `/{cluster_id}\0route/`, `/{cluster_id}\0sess/`, `/{cluster_id}\0share/`, `/{cluster_id}\0will/`), or split `cluster_id` into a leading PK column if multiple clusters share one `lake_mqtt` tenant.
- **Versioned Optimistic-CAS `KvTransaction` protocol (works identically on OceanBase `READ COMMITTED` and MySQL 8 `REPEATABLE READ`):**
  1. `txn.get(k)`: check local `write_set` first (read-your-own-writes); on miss, `SELECT v, ver FROM mqtt_kv WHERE k = ?` and record `read_set[k] = Option<u64>` (`None` if absent, `Some(ver)` if present).
  2. `txn.scan_prefix(prefix, limit)`: query `SELECT k, v, ver FROM mqtt_kv WHERE k >= ? AND k < ? ORDER BY k LIMIT ?`, record observed versions in `read_set`, and overlay `write_set` locally.
  3. `txn.put(k, v)` / `txn.delete(k)`: buffer in `write_set`.
  4. `txn.commit()`: open SQL tx and iterate over `read_set ∪ write_set` in **sorted ascending key order** (preventing multi-key deadlocks):
     - **`read_set[k] == None` + `Put(v)`:** Execute plain `INSERT INTO mqtt_kv (k, v, ver) VALUES (?, ?, 1)` (NO `ON DUPLICATE KEY UPDATE`). If a concurrent transaction inserted `k` first, map MySQL/OceanBase Error **`1062` (`ER_DUP_ENTRY`)** -> rollback & return **`KvError::Conflict`**!
     - **`read_set[k] == Some(old_ver)` + `Put(v)`:** Execute `UPDATE mqtt_kv SET v = ?, ver = ver + 1 WHERE k = ? AND ver = ?`. If `rows_affected() == 0`, rollback & return **`KvError::Conflict`**.
     - **`read_set[k] == Some(old_ver)` + `Delete`:** Execute `DELETE FROM mqtt_kv WHERE k = ? AND ver = ?`. If `rows_affected() == 0`, rollback & return **`KvError::Conflict`**.
     - **Read-only `read_set[k]` (not in `write_set`):** Execute `SELECT ver FROM mqtt_kv WHERE k = ? FOR UPDATE` and verify the current `Option<u64>` still equals `read_set[k]`; on mismatch, rollback & return **`KvError::Conflict`**.
     - **Blind writes (not in `read_set`, e.g. `sess/by_broker`, `will/due`, `sess/exp`):** Execute `INSERT INTO mqtt_kv (k, v, ver) VALUES (?, ?, 1) ON DUPLICATE KEY UPDATE v = VALUES(v), ver = ver + 1` or `DELETE FROM mqtt_kv WHERE k = ?`.
     - Map transient lock/conflict errors **`1062`**, **`1205`** (lock wait timeout), **`1213`** (deadlock), and SQLSTATE **`40001`** to **`KvError::Conflict`** so callers (`acquire_session_lease`, `cleanup_disconnect`, `will.rs`) retry cleanly.

---

## 4. Hard Limits & Compatibility Matrix

Checked against OceanBase 4.3.5 LTS / 4.6.0 specifications and LakeStream's actual schemas:

| Limit / Behavior | OceanBase (`>= 4.3.3`) | Consequence & Action for LakeStream |
|---|---|---|
| **Minimum version** | `GET_LOCK` present in `>= 4.3.3` (absent in 4.2.2); OUTROW LOB scan improvements in `>= 4.3.2` | Pin **OceanBase >= 4.3.3** (recommend **4.3.5 LTS** or **4.6.0+**). |
| **In-row length** | `1.5 MB` | All catalog rows and `<= 64 KiB` MQTT chunks fit comfortably in-row. |
| **`MEDIUMBLOB` / `LONGBLOB`** | `16,777,215` / `536,870,910` bytes | Keep `MEDIUMBLOB` for `producer_state`, group metadata, and `mqtt_kv.v` (all chunked payloads `<= ~68 KiB`). Tune `ob_default_lob_inrow_threshold = 65536` on `lake_mqtt`. |
| **Primary key size** | `16 KB` max (up to 64 columns) | Cap `mqtt_kv.k` at `VARBINARY(16000)` and reject keys `> 16_000` bytes with `KvError::InvalidArgument`. |
| **Tenant user format** | `user@tenant` (e.g. `root@test`, `root@lake_metadata`); bare `root` targets internal `sys` tenant | Percent-encode `mysql_username` (`root%40test`) in **both** `StreamManagerConfig::mysql_url()` and `BrokerConfig::mysql_url()`. Never deploy user tables in the `sys` tenant. |
| **Collation / `charset`** | Binary collations return `VARCHAR` as `VARBINARY` | Force `charset=utf8mb4` via `MySqlConnectOptions` in **both** `MetadataStore::connect` and `BrokerMetadataStore::connect`. |
| **Transaction isolation** | Default `READ-COMMITTED` | Compatible with post-`8941181` ATG (`FOR UPDATE` first) and versioned `(k, v, ver)` CAS `SqlKvStore`. |
| **Auto-increment mode** | Default `order` since 4.0 (`noorder` is uniqueness-only) | Keep portable MySQL DDL; enforce `default_auto_increment_mode = 'order'` at the `lake_metadata` tenant level. |
| **Lock & conflict errors** | `1062` (dup key), `1205` (lock timeout), `1213` (deadlock), `40001` | Map all four to `KvError::Conflict` in `SqlKvStore`; ATG already retries `1213`/`1205`/`40001`. |

---

## 5. Deployment Topology & CI Integration

### Production Multi-Tenant Topology

| Stage | Topology | Tenants & Isolation |
|---|---|---|
| **Stage 1 (Edge / Small Deployments)** | 1 standalone OBServer (`oceanbase/oceanbase-ce:4.3.5-lts`, `MODE=slim` or standalone) | Single user tenant (`lake_metadata` + `lake_mqtt` on 1 host) |
| **Stage 2 (HA Production)** | 3 OBServers across 3 AZs (Paxos `RF=3`) | `lake_metadata` (`lake_stream` + `lake_broker` schemas) + `lake_mqtt` (`mqtt_kv`) with separate resource units so LOB compaction never stalls extent seals or ATG cold misses |
| **Stage 3 (Large IoT Scale-Out)** | `N >= 3` OBServers across 3 AZs | Scale `lake_mqtt` unit count & range-partition `mqtt_kv` by `/{cluster_id}\0{prefix}` across nodes; `lake_metadata` unchanged |

`MemoryKvStore` remains available for hermetic fast unit/CI tests; `TikvStore` remains optional behind the `tikv` Cargo feature; `SqlKvStore` (`kv_backend = "sql"`) becomes the unified production default targeting the `lake_mqtt` tenant.

### GitHub Actions CI Integration (`.github/workflows/rust.yml`)

During active development, both `build` and `coverage` jobs run against **MySQL 8.4** (`shogo82148/actions-setup-mysql@v1`) for fast container startup and rapid CI feedback, while keeping all OceanBase MySQL-mode connector safeguards (`charset=utf8mb4`, percent-encoded `user@tenant` URLs, `statement_cache_capacity(32)`, `.persistent(false)` on dynamic `QueryBuilder` SQL, and portable DDL) active so OceanBase CE `>= 4.3.3` remains a drop-in metadata backend for staging and production.

---

## 6. Validation Checklist Before Production Cutover

1. **Connector & Migration Smoke (`>= 4.3.5-lts`):** Boot `StreamManager` and `lake-broker` migrations against OceanBase `test`/`lake_metadata` tenant; confirm `GET_LOCK` returns `1` under concurrent startups, `charset=utf8mb4` decodes all `VARCHAR` columns cleanly, and `broker_binding`'s `topic_filter(255)` unique prefix index works as expected.
2. **ATG Generalization & Ordering:** Verify `default_auto_increment_mode = 'order'` on `lake_metadata`; run multi-broker `atg_generalization_bounds_streams_across_two_brokers` under `READ COMMITTED` and verify zero split topics and clean deadlock retry handling.
3. **Versioned CAS `SqlKvStore` Correctness:**
   - Run concurrent first-time `CONNECT` conflict tests verifying two brokers racing on an absent `sess/lease/{client_id}` produce one success (`epoch = 1`) and one `KvError::Conflict` (`1062`), never dual `epoch = 1`.
   - Run full `tests/mqtt` suite against `SqlKvStore` (cross-node takeover, wildcard retained with `> 32 KiB` / `> 64 KiB` chunked payloads, delayed & dead-broker wills, `sess/fmin` filter floors, cursor prefix scans).
4. **Key Bounds & Partition Ordering:** Verify keys `> 16,000` bytes are rejected with `KvError::InvalidArgument`, and verify range-partitioned `mqtt_kv` returns keys in strict lexicographic order across `/{cluster_id}\0` prefixes without hash-partition scatter.

---

## 7. Sources

- LakeStream codebase: [`components/stream-manager/migrations/V1__initial_schema.sql`](../components/stream-manager/migrations/V1__initial_schema.sql), [`components/stream-manager/src/metadata.rs`](../components/stream-manager/src/metadata.rs), [`components/broker-core/migrations/V1__broker_initial_schema.sql`](../components/broker-core/migrations/V1__broker_initial_schema.sql), [`components/broker-core/src/metadata.rs`](../components/broker-core/src/metadata.rs), [`components/broker-core/src/atg.rs`](../components/broker-core/src/atg.rs), [`components/kv-store`](../components/kv-store), [`components/protocol-mqtt/src/keys.rs`](../components/protocol-mqtt/src/keys.rs), [`components/protocol-mqtt/src/session/lifecycle.rs`](../components/protocol-mqtt/src/session/lifecycle.rs).
- OceanBase 4.3.5 LTS / 4.6.0 specifications: product limits (`1.5 MB` row, `16 KB` primary key, `MEDIUMBLOB`/`LONGBLOB`), `ob_default_lob_inrow_threshold`, `SELECT ... FOR UPDATE`, `GET_LOCK` (`>= 4.3.3`, unsupported in 4.2.2), default `READ-COMMITTED` isolation, default `order` auto-increment mode (`>= 4.0`), and OUTROW LOB scan improvements (`>= 4.3.2`).
