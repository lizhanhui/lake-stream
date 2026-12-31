# SQS on the Lake Stream broker

The chart's **one broker Deployment** runs `lake-broker --config` with SQL
membership, Kafka, optional MQTT and optional TLS SQS. Enable both
`broker.enabled` and `broker.sqs.enabled`; leave SQS off until the storage,
key and encryption checks below pass. SQS settings in this guide are under
`broker.sqs` unless otherwise noted. This is a bounded qualification setup,
not an HA or AWS compatibility guarantee. Run commands from the repository root.

The Deployment routes via PartitionManager (PM) to ranges hosted **inside
normal brokers**. It neither starts a separate partition server nor clones a
`[partition.host]` identity across replicas. Supply a stable, per-host broker
configuration for each owner outside this Deployment (section 2). Existing
owners and managers must be reachable before enabling SQS. Keep the deployment
private and use an enforcing network plugin.

The endpoint serves **same-account Standard queues** (JSON; optional Query/XML via
`enableQuery`). FIFO and DLQ routing are independent opt-ins. Asynchronous move
tasks, resource policies and cross-account access are unavailable. A Standard message group is a
fairness hint, not an ordering or deduplication guarantee. Consumers must tolerate
redelivery for both queue types.

### FIFO qualification

Set `enableFifo: true` (broker TOML: `enable_fifo = true` in `[sqs]`) consistently
on all serving replicas. Use a fresh qualification table and the same P6-capable
build on all workers. The switch gates client access, not maintenance. Do not
roll back to a writer that does not understand FIFO records.

- Create a name ending in `.fifo` (80 characters total maximum) with
  `FifoQueue=true`. Queue type cannot change. Only queue-wide deduplication and
  per-queue throughput are supported; high-throughput FIFO is not.
- Every send needs a group ID. Supply a deduplication ID or enable
  `ContentBasedDeduplication=true` for a SHA-256 hash of body bytes only.
  An explicit ID takes precedence. A matching ID anywhere in the queue returns
  the original send result for five minutes, even after delete or purge.
  Do not set per-message delay. Queue delay changes affect unreceived messages only.
- Delivery order follows successful publication within each group. A receive can
  return a contiguous window from a group; a live head blocks later members.
  Retry a lost receive with the same `ReceiveRequestAttemptId` and options within
  five minutes. An unchanged live lease gets the same handle and a visibility
  reset, not another receive count. A changed, expired, deleted or purged lease
  invalidates the retry. Neither retry window is extended by replay.
- Delayed-count queries inspect at most 1,024 never-received records; the
  approximate count can understate a large backlog. Use the SDK FIFO gate
  before admitting traffic. This is not an exactly-once processing guarantee.

Use Linux with synchronized time. Test read-only `adjtimex` inside the actual
container; a blocked syscall, unsynchronized kernel, reported error above 250 ms
or excessive drift fails SQS readiness. Fix time synchronization
and syscall access before admitting traffic; do not grant clock-setting privileges.

Per broker, each account shares 64 storage requests, 512 parked receives,
64 MiB of authenticated request memory and 56 MiB of response reservations
across its principals. Each account has 10,000 queue slots including reservations
and 100,000 lifetime creations. Each slot defaults to 120,000 concurrent leases
(`maxInFlight`) and 16 GiB of live body and user attribute bytes (`maxLiveBytes`).
Set the same limits on all replicas. These are logical limits: retired generations,
failed publications, replication, WAL and physical retention need separate capacity.

### Dead-letter routing qualification

Use a fresh qualification table and a P7a-capable build on all replicas and
maintenance workers. Set `enableDlq: true` (broker TOML: `enable_dlq = true`).
This gates graph configuration and reverse listing. Disabling the switch does
not detach existing policies or cancel durable work. Detach sources before
turning it off and never downgrade a writer against this table.

1. Create the target first, in the same account, region and queue type. Prefer a
   longer retention period than the source. With no `RedriveAllowPolicy`, it accepts
   all eligible sources. A JSON string can instead select `denyAll` or `byQueue`
   with one to ten distinct `sourceQueueArns`. Explicit sources must be in the
   caller's `GetQueueAttributes` scope.
2. On source creation or update, supply `RedrivePolicy` as a JSON string with
   `deadLetterTargetArn` and optional `maxReceiveCount` (1–1000, default 10).
   The caller also needs `SendMessage` on the target. Grant
   `ListDeadLetterSourceQueues` on the target and visible sources. Restart listing
   if a graph change invalidates a page token.
3. A receive following N failed deliveries moves the message instead of issuing
   delivery N+1. Standard keeps the original retention base. FIFO resets the
   enqueue time and uses the original message ID for deduplication. A moving
   FIFO head blocks its group until settlement; DLQs can break end-to-end order.
4. Set `RedrivePolicy` to the empty string on each source before deleting a
   referenced DLQ or tightening its allow list to exclude that source. Monitor
   `sqs_dlq_transfers_total`, `sqs_dlq_rejections_total`, `sqs_dlq_expired_total`
   and sweep errors. A full target or a lower target message size limit leaves
   the message on the source with a five-second retry delay. Investigate stalled
   copies immediately; do not trim payloads or remove recovery rows.

## 1. Build and start storage

~~~sh
docker build -f deploy/Dockerfile -t lake-stream:0.32.0 .
# Or build the same executables locally:
cargo build --release --locked -p lake-stream -p partition-manager \
  --bin stream-manager --bin partition-manager --bin extent-node --bin lsctl --bin lake-broker
~~~

Use /app in the image (override its shell entrypoint with the indicated executable),
or target/release locally. Mount persistent volumes writable by UID 10001. Run
these as separate supervised processes on a trusted, authenticated private network;
synchronize their clocks. PM control has no caller authentication, and PS HMAC
does not encrypt traffic. Restrict PM administration and protect internal traffic
independently of the chart. Use distinct least-privilege object-store identities
for EN and PS, never the request-signing or PS RPC keys.

For a new qualification environment, create a **fresh** SM and PM group.
The chart's default SQL-backed SM and journal-disabled EN settings do **not**
meet this profile. Point the broker at preflighted storage as in section 4.
A separate SQL database for broker membership and metadata is still required;
use the same broker database across replicas. Example first SM configuration for a bounded
single-voter exercise (substitute private, reachable addresses throughout):

~~~toml
metadata_backend = "raft"
metadata_retention_secs = 0
bind_ip = "0.0.0.0"
advertise_ip = "10.1.0.10"
port = 9800
raft_port = 9802
raft_node_id = 1
raft_data_dir = "/data/sm-1"
[[raft_peers]]
node_id = 1
raft_addr = "10.1.0.10:9802"
rpc_addr = "10.1.0.10:9800"
~~~

Copy [the PM sample](../../../conf/partition-manager.toml) to pm-1.toml; keep
`metadata_backend = "raft"`, change cluster to `lake-stream-cluster`, listen to
`10.1.0.20:7900`, raft_addr to `10.1.0.20:7911` and raft_data_dir to
`/data/pm-1`. Run each in its own container/process:

~~~sh
/app/stream-manager --config /config/sm-1.toml
/app/partition-manager /config/pm-1.toml
~~~

For quorum testing use **three voters per group**, with the same complete peer
list within each group and distinct IDs, stable addresses and persistent directories
per voter. Only the lowest PM voter sets `raft_bootstrap = true` once; change it to
false on restart. SM automatically initializes from the lowest ID on fresh storage.
Reopen original directories, never reinitialize after a lost disk. Keep all
manager peer ports private. PM cluster, owner `cluster_id` and `broker.clusterId` must match.

Run at least three journal-eligible ENs in independent failure domains. Start
`/app/extent-node --config /config/en-1.toml` and equivalents. Use distinct
node IDs, advertised addresses and durable per-node journal volumes. Example:

~~~toml
node_id = "en-1"
bind_ip = "0.0.0.0"
advertise_ip = "10.1.0.31"
port = 9801
stream_manager_addrs = ["10.1.0.10:9800"]
object_store_url = "s3://replace-with-dedicated-extent-bucket"
journal_path = "/data/en-1/journal.ring"
journal_size_bytes = 10737418240
journal_max_batch_bytes = 2097152
journal_direct_io = true
~~~

## 2. Bootstrap the table and start range-owning brokers

Keep the table dedicated to SQS (20 by default, must be >1). If enabling
MQTT, provision its retained/Will table 1 separately with full range coverage;
do not reuse SQS partition IDs, generations or storage prefixes. Keep
`mqtt_retained_table_id` consistent on every broker, including owners without
an MQTT listener. Embedded owners require JournalS3 with at least three replicas
for every non-MQTT range, even when the owner does not serve SQS.

For a **new, empty** PM only,
submit Bootstrap, Register and Assign in order. The current lsctl has status,
register and handoff commands but not Bootstrap or Assign. Use PM Execute, not
Publish. For a one-range exercise, save this as a temporary local
`examples/sqs_init.rs` under the workspace root and append **only** the
`async fn bootstrap` function from
[partition_probe.rs](../../../components/broker-core/examples/partition_probe.rs)
(it wraps PM Execute with the current term, revision and a request UUID). Capture
the command ID and expected revision before submission for reconciliation.
Do not run the full broker probe.

~~~rust
use std::env;

use broker_kv::control::{self, Change, Command, PartitionSpec, Server};
use broker_kv::{Managers, PartitionId, RangePartition, TableId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

#[tokio::main]
async fn main() {
    let pm = Managers {
        cluster: "lake-stream-cluster".into(),
        endpoints: vec!["10.1.0.20:7900".into()],
    };
    let map = pm.directory().await.unwrap().map;
    assert!(map.tables.is_empty() && map.servers.is_empty());
    let table = TableId(20);
    let partition = PartitionId(1);
    let spec = PartitionSpec {
        range: RangePartition { id: partition, table, lower: None, upper: None },
        generation: Uuid::parse_str(&env::var("GENERATION").unwrap()).unwrap(),
        binding: env::var("PS_PREFIX").unwrap(),
        managed_failover: true,
    };
    let server = Server {
        id: 1,
        incarnation: Uuid::parse_str(&env::var("INCARNATION").unwrap()).unwrap(),
        endpoint: "10.1.0.41:7921".into(),
    };
    let init = Change::Bootstrap { table, partitions: vec![spec] };
    let assign = Change::Assign {
        partition,
        expected_epoch: 0,
        server_id: server.id,
        incarnation: server.incarnation,
    };
    bootstrap(&pm, init).await;
    bootstrap(&pm, Change::Register(server)).await;
    bootstrap(&pm, assign).await;
}
~~~

Export fresh nonzero UUIDs for GENERATION and INCARNATION, and set PS_PREFIX
to a fresh durable object-store prefix URL, not the binding JSON file. Record
these values before running `cargo run --locked --example sqs_init` once.
For multiple ranges submit one ordered, gapless, nonoverlapping half-open cover
including both outer infinities. Use distinct IDs, generations and prefixes per
range. Register each stable broker partition endpoint and assign each range at epoch zero. On ambiguous
outcomes stop, inspect PM View/receipts and reconcile with the original request ID,
revision and change, refreshing only the term. Never rerun initialization blindly.

Set the same protected LAKE_PS_RPC_KEY on owners and routing brokers. For each
owner, start from [the normal broker config](../../../conf/lake-broker.toml).
Save a separate broker-1.toml, substituting the registered server ID, INCARNATION
UUID, advertised host and stable endpoint. Inject MYSQL_PASSWORD from a Secret.
Never share a static host configuration between replicas, including during a
rolling upgrade. The example serves Kafka and embeds partition hosting; enabling
SQS or MQTT on owners is independent of serving partition RPC.

~~~toml
cluster_id = "lake-stream-cluster"
stream_manager_addrs = ["10.1.0.10:9800"]
bind_ip = "0.0.0.0"
advertise_host = "10.1.0.41"
health_port = 9812
kafka_port = 9092
mqtt_port = 0
mesh_port = 9093
mysql_host = "mysql"
mysql_user = "lake_broker"
mysql_database = "lake_stream"
[partition]
managers = { cluster = "lake-stream-cluster", endpoints = ["10.1.0.20:7900"] }
rpc_key_env = "LAKE_PS_RPC_KEY"
timeout_ms = 5000
[partition.host]
server = { id = 1, incarnation = "REPLACE_WITH_INCARNATION", endpoint = "10.1.0.41:7921" }
listen = "0.0.0.0:7921"
partitions = [{ id = 1, mode = "create" }]
storage_class = "journal_s3"
replication_factor = 3
max_in_flight = 1
keepalive_ms = 86400000
concurrency = 8
~~~

~~~sh
/app/lake-broker --config /config/broker-1.toml
/app/lsctl --pm-addr 10.1.0.20:7900 partition status
~~~

Wait for Claim and Ready and check **every** range is published. Create is only
for unclaimed new assignments. Provide a separately registered standby with
`partitions = []` for controlled moves. A restart cannot assume the prior session.
Use `lsctl ... partition move 1 --target 2 --wait` for planned maintenance;
for failures use managed BeginFailover/GrantFencing with WAL **and** manifest
evidence, or verified external isolation per the
[handoff procedure](../../../components/partition-manager/README.md#controlled-handoff).
Never promote on a timeout, reclaim a missing binding or recreate missing storage.

## 3. Preflight, keys and one-time provisioning

Run against copies of **all effective** storage configurations before rollout.
Pass only range-owning brokers (including standbys) to `--broker`:

~~~sh
chart=deploy/helm/lake-stream
python3 "$chart/tests/preflight.py" --sm sm-*.toml --pm pm-*.toml --en en-*.toml --broker broker-*.toml
python3 -B "$chart/tests/render.py"  # Python 3.11+, PyYAML, Helm
~~~

The static preflight is necessary but cannot verify disk durability, running
versions, capacity or object lifecycle. Check the following independently:

- Disable pruning only for bounded tests. Otherwise require SM metadata retention
  ≥1,382,400 seconds (16 days), longer for extended recovery. Object retention
  must outlast this and the [PS WAL/checkpoint recovery floor](../../../components/slatedb-wal/README.md).
  Verify old records by actual cold reads and replay after restart. Do not inherit
  a three-day trim policy or silently change a shared cluster. Alert before trim
  reaches a live pointer or WAL floor; logical expiry does not imply physical deletion.
- Qualify RF3 JournalS3 payloads and WAL, ≥8 MiB initial extents, 4 KiB-aligned
  2 MiB journal batches, ring space, actual eligible replicas and read budgets.
  Exercise 1 MiB messages including framing and attributes. Reject volatile fallback.
- SQS-managed encryption is **not provided**. Encrypt disks, backups and object
  stores independently. Only then opt in to acknowledgeNoSse. Use a dedicated
  storage namespace, bound growth and monitor compacted rows, orphans and timer lag.

Provide existing, distinct namespace Secrets through your secret manager. Never
put key material in Helm values or ConfigMaps. Use independent random printable
keys of at least 32 bytes each, no trailing newline (raw environment strings).

| Values field | Secret keys |
|---|---|
| mysql.existingSecret | password (broker database credential) |
| tlsSecret | tls.crt (PEM chain matching the public origin), tls.key (PEM private key) |
| broker.partition.rpcSecret | key (same PS RPC key as all hosts) |
| receiptSecret, paginationSecret | key in each separate Secret, shared across all SQS replicas |
| identities[].secret | access (unique ASCII ID without whitespace, comma or slash), secret (signing key), token only with sessionToken: true |

Use exact action names without prefixes or wildcards; single-message actions
also grant their batch equivalents. Limit each identity by account and queuePrefix.
For temporary credentials set notBeforeMs and expiresAtMs (Unix milliseconds).
To rotate signing keys, first distribute the next key as previousReceiptSecret or
previousPaginationSecret for verification on all replicas. Then swap active and
previous and keep the old verification key through the outstanding validity window.
Use versioned Secret names; in-place changes to environment Secrets need a restart.

On **newly provisioned storage only**, use a normal broker configuration with
SQL, the same SM and PM addresses, [sqs] settings, keys, TLS paths, grants and
acknowledgment as the intended release. Keep traffic blocked. Set
`provision = true` **inside [sqs]** for one supervised
`/app/lake-broker --config /config/initialize.toml` instance without a host
identity. Wait for `/readyz/sqs` after sentinel initialization per range, then
stop that instance and restore false. The Deployment always renders
`[sqs].provision = false`. Missing sentinels on reopen are a recovery incident,
not a reason to re-enable provisioning.

## 4. Deploy dark, qualify, then admit traffic

For a **fresh release** using the existing, qualified SM and EN pods, adapt this
site.yaml fragment (never scale down a running storage cluster for this):

~~~yaml
mysql:
  host: mysql
  username: lake_broker
  existingSecret: lake-broker-db
streamManager:
  replicas: 0
extentNode:
  replicas: 0
broker:
  enabled: true
  clusterId: lake-stream-cluster
  smHosts: [sm-1]
  mqttPort: 0
  partition:
    pmHosts: [pm-1]
    rpcSecret: lake-ps-rpc
  sqs:
    enabled: true
    acknowledgeNoSse: true
    origin: https://sqs.example.test:9324
~~~

Select an immutable image, provide actual Secret names and least-privilege
identities, and set the exact HTTPS origin (include nondefault port, no path).
Use bare hostnames or IPv4 addresses for all required SM and PM voters. Confirm
that advertised addresses, DNS, SQL access and CNI enforcement work; other
policies can add access. Keep the broker Service private (ClusterIP).

- Label same-namespace storage pods `lake-sqs-storage=sm|en|pm|ps` respectively
  for SM, EN, PM and **range-owning brokers** on TCP 9800, 9801, 7900 and 7921.
  Permit reciprocal ingress on those pods. Restrict internal SQL, broker mesh
  (9093) and Kafka forwarding (9092) traffic to the required peers; when owners
  participate in the same membership, authorize these peers in both directions
  with site policies. Do not add blanket egress.
- Set `broker.mqttPort: 1883` only after provisioning table 1. The plaintext
  MQTT port is restricted to trusted `lake-mqtt-client=<release>` pods. For TLS
  SQS label trusted gateway or test pods `lake-sqs-client=<release>`. Target
  `<release>-broker` on the SQS Service port with TLS passthrough and idle/read
  timeouts **≥35 s**. Preserve signed Host, URI, query, headers and body bytes
  verbatim. No rewriting, redirects or signing bypasses.
- `/healthz` is process liveness and `/readyz` is shared broker readiness. Neither
  establishes SQS availability. Check **each backend's** `/readyz/sqs` on the
  internal health port (9812) before routing SQS traffic and continuously at the
  gateway; do not evict healthy Kafka/MQTT endpoints on SQS-only failures. The
  private `<release>-broker-metrics` Service also exposes this port. Restrict
  `lake-sqs-monitor=<release>` to trusted checks and scrapers. Keep kubelet probe
  paths reachable.

~~~sh
helm lint --strict "$chart" -f site.yaml
helm template canary "$chart" -f site.yaml
helm upgrade --install canary "$chart" -f site.yaml --wait
~~~

From an authorized canary pod run the [SDK smoke](../../../tests/sqs/sdk/) with
LAKE_SQS_ENDPOINT, LAKE_SQS_REGION, LAKE_SQS_ACCESS_KEY_ID,
LAKE_SQS_SECRET_ACCESS_KEY and AWS_CA_BUNDLE injected privately:

~~~sh
LAKE_SQS_QUEUE_PREFIX=canary- python3 -B tests/sqs/sdk/interop.py smoke
~~~

Require a round trip through the advertised URL across replicas, a denied
out-of-prefix operation and recovery after restart before expanding beyond one
test account. Alert on missing payloads, clock or readiness failures, recovery
lag, blocked transfers and storage growth. To roll back, stop new traffic and
drain requests, retain compatible recovery workers, persisted KV, bindings and
streams. Never run older writers over unknown formats. Migrating clients must
refresh queue URLs and receipts; outstanding handles do not transfer.
