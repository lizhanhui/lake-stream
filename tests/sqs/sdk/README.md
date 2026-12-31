# SQS acceptance clients

For external gates, use a disposable, pre-provisioned unified broker with SQS enabled.
Broker startup requires its metadata database; the SDK clients need no SQL credentials,
AWS account, public endpoint or MinIO keys. Install dependencies separately. Run clients in a network
that denies public and database egress; the local origin checks are not a network sandbox.

## Offline contracts

Use independent environments so the old Query transport cannot leak into JSON jobs. From the
repository root, with Python 3.11+ and venv available:


```sh
tmp=$(mktemp -d)
python3 -m venv "$tmp/json"
python3 -m venv "$tmp/query"
"$tmp/json/bin/pip" install boto3==1.44.18 botocore==1.44.18
"$tmp/query/bin/pip" install boto3==1.28.0 botocore==1.31.0
for codec in json query; do
  "$tmp/$codec/bin/python" -B tests/sqs/sdk/test_contract.py
done
```

Each run checks the API version and all 23 operation names against the reviewed profile manifest,
compares the canonical model SHA-256 (sorted compact JSON), request/response members and modeled
errors, and replays SDK-generated requests and error responses without a network transport.
The signing input named `fixture` is public dummy data used **only** by the offline transport.
The manifest's error tuples mean legacy code, JSON status, XML status. Snapshots describe targets,
not a claim that every action is implemented. For an intentional model update, review both
`python -B tests/sqs/sdk/snapshot.py` outputs before replacing the respective snapshots under
`tests/sqs/fixtures`. Do not refresh them as part of a test.

## Local adapter and distributed gates

With the chosen Python environment first on PATH, run from the repository root.
The local tests allocate loopback endpoints and ephemeral credentials, use a real
partition store and substitute only the immutable payload log. The Java/JS gate
also needs NODE_PATH and LAKE_SQS_JAVA_CP from the installation steps below.

~~~sh
cargo test --locked -p protocol-sqs
cargo test --locked -p protocol-sqs --lib sdk_ -- --ignored --skip sdk_java_and_javascript
cargo test --locked -p protocol-sqs --lib sdk_java_and_javascript -- --ignored
cargo test --locked -p protocol-sqs --lib live_clock_preflight -- --ignored
~~~

For the journaled TLS cluster, use Linux with synchronized time, the JSON Boto3
pin, strace, OpenSSL, Docker with mysql:8.4 and permission to enter a network namespace.
The runner builds before isolation, starts a disposable MySQL server with networking disabled and runs the binaries in its loopback-only namespace. No external database is used. PM declares `[[tables]]` for SQS (table 20) and MQTT (table 1), and every broker enrolls its embedded PS automatically via flat `[partition]`. The three-listener test uses identical queue/topic names, checks both directions of isolation before and after same-endpoint fenced restart with unchanged broker TOML, then drains a parked receive. Recovery includes a full cluster shutdown past the PS receipt window and automatic PM-fenced recovery on restart, not just a frontend restart.
Concurrent FIFO sends are checked against publication sequence. An outstanding
receive attempt and its original handles, group blocking and queue-wide send
deduplication must survive that restart. The DLQ case reads one previously moved
message and routes another after restart, then deletes the source before reading
both payloads from the target.

~~~sh
bash tests/sqs/sdk/run-isolated.sh
# To run only the unified protocol scenario:
bash tests/sqs/sdk/run-isolated.sh unified_broker_isolates_queues_across_restart
~~~

## Live gates

Inject dedicated test-only `LAKE_SQS_ACCESS_KEY_ID` and `LAKE_SQS_SECRET_ACCESS_KEY` (optional
`LAKE_SQS_SESSION_TOKEN`). Set `LAKE_SQS_ENDPOINT` to an isolated origin, optionally
`LAKE_SQS_ENDPOINT_B` for a second broker and `LAKE_SQS_ORIGIN` for a different advertised
origin; both default to the first endpoint. Allow only HTTPS on private IPs, `.test` and
`.svc.cluster.local`, or explicit loopback development HTTP(S). Set `AWS_CA_BUNDLE` to the test CA
and `LAKE_SQS_TRUSTSTORE` to a JVM truststore for a private CA. Default region is `us-east-1`,
override with `LAKE_SQS_REGION`. No TLS verification or SDK checksum opt-outs.

Run on both Python environments, first normally then with `--no-retry`. Every invocation owns
unique queues and deletes them on exit. `smoke` accepts `LAKE_SQS_QUEUE_PREFIX=canary-` for narrow
ACLs. Extended gates require permission on `lake-sdk-` queues and list access.

```sh
"$tmp/json/bin/python" -B tests/sqs/sdk/interop.py smoke
"$tmp/query/bin/python" -B tests/sqs/sdk/interop.py standard --no-retry
# Requires enable_fifo on both brokers. Exercise both JSON and Query/XML.
"$tmp/json/bin/python" -B tests/sqs/sdk/interop.py fifo --no-retry
"$tmp/query/bin/python" -B tests/sqs/sdk/interop.py fifo --no-retry
# Requires enable_dlq and enable_fifo, ListDeadLetterSourceQueues and a queue
# prefix restricted to lake- or lake-sdk- (also checks a denied target).
"$tmp/json/bin/python" -B tests/sqs/sdk/interop.py dlq --no-retry
"$tmp/query/bin/python" -B tests/sqs/sdk/interop.py dlq --no-retry
# Requires a second account, with its own list permission, via LAKE_SQS_OTHER_ACCESS_KEY_ID,
# LAKE_SQS_OTHER_SECRET_ACCESS_KEY and optionally LAKE_SQS_OTHER_SESSION_TOKEN.
"$tmp/json/bin/python" -B tests/sqs/sdk/interop.py isolation
# Capacity gate: creates and tears down 1,001 independent queues and streams.
"$tmp/json/bin/python" -B tests/sqs/sdk/interop.py pagination
```

For the other clients use Node 22+, JDK 17+, Maven and AWS CLI v2 **2.27.49**. Install SDKs
before isolating the network. The runner only passes dedicated test credentials to the children.
The CLI checks ListQueues; Java validates checksums and JS exercises both QueueUrl endpoint modes.
Run the JS case with distinct ingress and advertised origins to verify endpoint selection.

```sh
npm install --prefix "$tmp/js" --ignore-scripts @aws-sdk/client-sqs@3.1200.0
export NODE_PATH="$tmp/js/node_modules"
mvn -B -f tests/sqs/sdk/pom.xml dependency:build-classpath -Dmdep.outputFile="$tmp/classpath"
export LAKE_SQS_JAVA_CP="$(cat "$tmp/classpath")"
for sdk in java js cli; do
  "$tmp/json/bin/python" -B tests/sqs/sdk/clients.py "$sdk"
  "$tmp/json/bin/python" -B tests/sqs/sdk/clients.py "$sdk" --no-retry
done
```

## P9: capacity matrix

The Cargo launcher uses the same pinned Boto3 client as the SDK gates. It cannot stop
processes, move ranges or change infrastructure. Preview the cost **before** connecting:

```sh
export LAKE_SQS_PYTHON="$tmp/json/bin/python"
cargo bench --locked --bench sqs_cluster -- --matrix --dry-run
# Single bounded case against the disposable endpoint configured above:
cargo bench --locked --bench sqs_cluster -- --queues 1 --clients 32 --calls 500 --batch 10 --size 1024
# Only after sizing the cluster and reviewing the dry run:
cargo bench --locked --bench sqs_cluster -- --matrix --confirm-sized
```

The default matrix has 30 Standard cases: 1 vs 1,000 queues, 1/32/256 competing workers,
1/10 entries and 1,024/65,536/1,048,576 decoded bytes per message. The aggregate limit
excludes 10 × 1 MiB; the Standard SDK gate checks oversized batch rejection. Five more
hot-queue cases use 32 workers: `park` (empty 20 s polls), `wake` (publish while polls are
outstanding), `short` (1 s leases), `noisy` (one quiet Standard group call per 20 sends)
and `timers` (1 s delayed sends). Select individual cases with `--scenario` and the sizing
options instead of `--matrix`. `--calls` counts total send calls per case, not per worker.
Use `--pause SECONDS` for a manual intervention after sends, except in wake mode.

At 1,000 calls/case this creates **15,020 unique queues** over the run and sends
10,689,536,000 payload bytes before RF3, WAL, indexes or retries. Budget lifetime queue
reservations, idle streams, extent and journal capacity, object storage and deletion lag.
Dry-run JSON shows logical payload size per case, not a physical storage estimate.
Use distinct broker ingress endpoints for cross-replica measurements. Repeat with
`--no-retry` for diagnostics and with the isolated Query interpreter for that profile.

Each JSON report includes completed messages/s (including parks and pauses), client CPU,
logical payload bytes per SDK operation, final SDK error rate, retries on returned responses,
and p50/95/99 milliseconds. Dwell starts at send acknowledgement, wake at send start.
Timer lag is client-observed receipt time minus server SentTimestamp and delay; it includes
backlog, retries and clock error. Keep clocks synchronized and collect broker metrics alongside
these samples. The gate requires exactly one matching delivery and delete per accepted ID,
including queue, entry-specific body and MD5 checks. Unexpected duplicates, partial batches,
SDK errors, early timers and missing IDs fail the case. Because a stale delete can return
success, a delete must complete within the visibility budget measured conservatively from
receive start. Short mode also checks for residual deliveries after the lease and clock guard.
An empty poll, an approximate counter or teardown alone never proves removal or expiry.

## P9: isolated failure qualification

Use the Linux prerequisites and PM build above. This test runs without an external endpoint:

```sh
bash tests/sqs/sdk/run-isolated.sh distributed_sqs_qualification
```

The first two ten-entry batches stay outstanding while the fixture restarts the routing peer,
loses and restores PM quorum, kills the queue's active EN primary, then loses SM quorum.
Both outages must withdraw SQS readiness on both brokers and return ServiceUnavailable. SM
loss can terminate the WAL writer; the test stops the cluster and reopens the persisted
range on a fenced replacement embedded PS at a higher epoch. It checks a flushed object against the
original bytes on a fourth EN with an empty journal and drains the original SDK ledger with
retries off. Object storage here uses the fixture's filesystem backend, not a cloud bucket.

Additional probes skew the SDK signing clock in both directions, delay a receive reply
past its lease and verify that its stale delete cannot invalidate the replacement lease.
Small workload samples exercise the three sizes, parks, wakes, fairness, timers and short
leases with normal receive retries. These are correctness checks, not a sustainable load
or a promotion decision. Run the companion distributed test too for past-TTL, FIFO and DLQ
recovery. Neither test modifies the host clock or any externally provisioned cluster.
