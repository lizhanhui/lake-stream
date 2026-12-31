# lake-sqs: standalone TLS endpoint

The chart is **disabled by default**. It installs only a client-only Deployment,
ClusterIP Service, ConfigMap and NetworkPolicy. It never creates storage, voters,
Secrets, credentials or format sentinels. Use a dedicated private namespace and
an enforcing network plugin. This is a bounded qualification setup, not an HA or
AWS compatibility guarantee. Run commands below from the repository root.

The endpoint serves **same-account Standard queues** (JSON; optional Query/XML via
`enableQuery`). FIFO and DLQ routing are independent opt-ins. Asynchronous move
tasks, resource policies and cross-account access are unavailable. A Standard message group is a
fairness hint, not an ordering or deduplication guarantee. Consumers must tolerate
redelivery for both queue types.

### FIFO qualification

Set `enableFifo: true` (standalone: `enable_fifo = true` in `[sqs]`) consistently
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
or excessive drift takes the endpoint out of readiness. Fix time synchronization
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
maintenance workers. Set `enableDlq: true` (standalone: `enable_dlq = true`).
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

Create a **fresh** SM and PM group. Example first SM configuration for a bounded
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
`metadata_backend = "raft"`, change cluster to `lake-sqs`, listen to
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
manager peer ports private. PM cluster, host cluster_id and SQS clusterId must match.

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

## 2. Bootstrap the table and start storage-only PS hosts

Keep the table dedicated to SQS (20 by default). For a **new, empty** PM only,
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
        cluster: "lake-sqs".into(),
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
range. Register each stable PS and assign each range at epoch zero. On ambiguous
outcomes stop, inspect PM View/receipts and reconcile with the original request ID,
revision and change, refreshing only the term. Never rerun initialization blindly.

Set the same protected LAKE_PS_RPC_KEY on hosts and clients. Save ps-1.toml,
substituting the registered INCARNATION UUID:

~~~toml
cluster_id = "lake-sqs"
sm_addrs = ["10.1.0.10:9800"]
health_listen = "0.0.0.0:9810"
[partition]
managers = { cluster = "lake-sqs", endpoints = ["10.1.0.20:7900"] }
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
/app/lake-broker --partition-host-only --config /config/ps-1.toml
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

Run against copies of **all effective** configuration files before rollout:

~~~sh
chart=deploy/helm/lake-sqs
python3 "$chart/tests/preflight.py" --sm sm-*.toml --pm pm-*.toml --en en-*.toml --ps ps-*.toml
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
| tlsSecret | tls.crt (PEM chain matching the public origin), tls.key (PEM private key) |
| rpcSecret | key (same PS RPC key as all hosts) |
| receiptSecret, paginationSecret | key in each separate Secret, shared across all SQS replicas |
| identities[].secret | access (unique ASCII ID without whitespace, comma or slash), secret (signing key), token only with sessionToken: true |

Use exact action names without prefixes or wildcards; single-message actions
also grant their batch equivalents. Limit each identity by account and queuePrefix.
For temporary credentials set notBeforeMs and expiresAtMs (Unix milliseconds).
To rotate signing keys, first distribute the next key as previousReceiptSecret or
previousPaginationSecret for verification on all replicas. Then swap active and
previous and keep the old verification key through the outstanding validity window.
Use versioned Secret names; in-place changes to environment Secrets need a restart.

On **newly provisioned storage only**, adapt [lake-sqs.toml](../../../conf/lake-sqs.toml)
with the same addresses, keys, TLS paths, region, origin, grants and acknowledgment
as the intended release. Keep traffic blocked. Set top-level `provision = true`
for one supervised `/app/lake-broker --sqs-only --config /config/lake-sqs.toml`
instance. Wait for /readyz after sentinel initialization per range, then stop that
process and restore false. The chart never provisions. Missing sentinels on reopen
are a recovery incident, not a reason to re-enable provisioning.

## 4. Deploy dark, qualify, then admit traffic

The network policy assumes same-namespace backing pods labeled
`lake-sqs-storage=sm|en|pm|ps` respectively on TCP 9800, 9801, 7900 and 7921,
and CoreDNS labeled k8s-app=kube-dns in kube-system. Supply bare service names
or IPv4 addresses in smHosts and pmHosts, including all required voters. Confirm
advertised routes, DNS and CNI enforcement; other policies can add access. Do not
add blanket egress. Allow trusted same-namespace gateway or test pods with
`lake-sqs-client=<release>`. Admin HTTP stays off the Service; restrict
`lake-sqs-monitor=<release>` to private scrapers of /metrics. /healthz is process
liveness; only /readyz gates traffic. Keep kubelet probe paths reachable.

Copy values.yaml to site.yaml, fill in the actual immutable image, addresses,
Secret names and HTTPS origin (include nondefault port, no path), then explicitly
set enabled and acknowledgeNoSse true. Ensure the TLS passthrough gateway targets
`sqs-<release>` on the configured Service port with idle/read timeouts **≥35 s**.
Preserve signed Host, URI, query, headers and body bytes verbatim. No rewriting,
redirects or signing bypasses.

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
