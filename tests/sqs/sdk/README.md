# SQS acceptance clients

These are **external-cluster tests**, not a bootstrap tool. Use a disposable, pre-provisioned
SQL-free Lake SQS cluster. No AWS account, public endpoint, MinIO keys, or database fixture is
needed. Do dependency installation separately. Run acceptance and benchmarks in a test network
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
pin, strace, openssl and permission to create a loopback-only network namespace.
Build dependencies before isolation. This run includes a full cluster shutdown
past the PS receipt window and a fenced reassignment, not just a frontend restart.
Concurrent FIFO sends are checked against publication sequence. An outstanding
receive attempt and its original handles, group blocking and queue-wide send
deduplication must survive that restart. The DLQ case reads one previously moved
message and routes another after restart, then deletes the source before reading
both payloads from the target.

~~~sh
cargo build --locked -p partition-manager
cargo test --locked --features fault-injection --test sqs_interop
unshare --net sh -c 'ip link set lo up && cargo test --offline --locked --features fault-injection --test sqs_interop -- --ignored --nocapture'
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

## Throughput and recovery workload

```sh
export LAKE_SQS_PYTHON="$tmp/json/bin/python"
cargo bench --bench sqs_cluster -- --queues 1 --clients 32 --calls 500 --batch 10 --size 1024
```

The Rust launcher uses the same boto3 client as the gates. `--calls` counts send calls total and
must cover every queue. Size the deployment first; compare 1 vs 1,000 queues, 1/32/256 workers,
1/10 entries, 1,024/65,536/1,048,576 decoded bytes per message. Ten 1 MiB messages cannot share a
batch. Repeat with `--scenario park` (empty 20 s polls), `short` (1 s leases), `noisy` (one quiet
group call per 20 sends, requires Standard fairness) and `timers` (delayed sends). Use
`--pause SECONDS` between write and read phases for externally controlled cold-cache, restart
or range-move tests; this runner never kills processes or changes infrastructure.

JSON reports end-to-end completed messages/s including parks and pauses, client CPU time,
logical payload bytes per SDK operation, SDK call error rate, and p50/95/99 milliseconds by phase.
Dwell is measured from send acknowledgement to receive, including time behind other producers.
The run fails on SDK errors, partial batches, checksum mismatches or unreconciled accepted IDs.
It does not infer storage state after ambiguous errors. Collect server resource and recovery
metrics independently; a passing client run is not distributed failure qualification.
