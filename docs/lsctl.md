# `lsctl` CLI Usage Guide

`lsctl` is Lake Stream's cluster administration CLI. It speaks Lake Stream's native FlatBuffers TCP wire protocol directly to Stream Manager (no HTTP health port or extra daemon required) to inspect cluster state and perform scheduled, zero-disruption `ExtentNode` decommissioning.

---

## Installation & Running

### From Source

```bash
cargo build --release --bin lsctl
./target/release/lsctl --help
```

Or invoke via `cargo run`:

```bash
cargo run --release --bin lsctl -- --sm-addr 127.0.0.1:9800 describe extent-node
```

### In Kubernetes / Docker

`deploy/Dockerfile` builds and installs `lsctl` at `/app/lsctl` inside the runtime image, so it can be invoked directly from any Stream Manager or Extent Node pod:

```bash
kubectl exec -it deploy/lake-stream-stream-manager -- \
  /app/lsctl --sm-addr 127.0.0.1:9800 describe extent-node
```

---

## Global Options

All global flags can be placed before or after the subcommand:

| Flag | Short | Env Var | Default | Description |
|---|---|---|---|---|
| `--sm-addr <ADDRS>` | `-s` | `LS_SM_ADDR` | `127.0.0.1:9800` | Stream Manager TCP address(es). Accepts comma-separated addresses for automatic multi-SM failover (e.g., `10.0.0.1:9800,10.0.0.2:9800`). |
| `--timeout-ms <MS>` | — | — | `10000` | Per-RPC request timeout in milliseconds. |
| `--output <FORMAT>` | `-o` | — | `table` | Output format: `table` (human-readable) or `json` (machine-readable). |
| `--help` | `-h` | — | — | Print help and examples for `lsctl` or any subcommand. |
| `--version` | `-V` | — | — | Print `lsctl` version. |

---

## Subcommands

### 1. `describe extent-node` (aliases: `desc`, `node`, `nodes`, `en`)

Inspect all registered Extent Nodes or detailed status of a single node (matched by `node_id` or `host:port`).

```bash
# List all registered ExtentNodes
lsctl describe extent-node

# Inspect a specific node by node_id or address
lsctl describe node en-1
lsctl describe en 10.0.0.11:9801

# JSON output for scripting
lsctl -o json describe extent-node
```

**Summary table columns:**
- `NODE_ID`, `ADDR`: Node registration identity and advertised TCP endpoint.
- `STATE`: `Alive` (eligible for placement), `Draining` (isolated; excluded from new placements while completing seals/flushes), or `Dead`.
- `AZ`, `PG`: Availability zone and placement group / rack fault domain.
- `PRIM`, `SEC`: Count of active current-epoch Primary and Secondary extents hosted on this node.
- `SEALED_S3`: Non-empty `Sealed` S3 extents on this node not yet `Flushed` to S3.
- `AT_RISK`: Sealed S3 extents that would drop to 0 in-memory copies if this node stopped now.
- `DRAIN_SAFE`: `true` when the node is not `Dead`, hosts 0 active extents, has 0 at-risk sealed S3 extents if stopped, and no cluster-wide active S3 extent is unready/under-replicated.
- `HB_AGE`: Time elapsed since the last heartbeat.
- `MEM_FREE/TOTAL`: Latest reported available / total system memory.

---

### 2. `describe stream` (alias: `s`)

Inspect a stream's current epoch and extents by numeric `stream_id` or `stream_name`.

```bash
# Describe all extents of a stream by name
lsctl describe stream orders-events

# Describe by numeric stream_id, showing only the 5 most recent extents
lsctl describe stream 12 --count 5

# JSON output
lsctl -o json describe stream orders-events
```

| Option | Short | Default | Description |
|---|---|---|---|
| `--count <N>` | `-n` | `0` | Maximum number of most recent extents to display (`0` = all extents, ordered latest first). |

Displays `EXTENT_ID`, `EPOCH`, `STATE` (`Active`, `Sealed`, `Flushed`), offset range `[START, END)`, timestamp range `[MIN_TS_MS, MAX_TS_MS]`, replica list (`P:<addr>(up|down)`, `S:<addr>(up|down)`), and `S3_KEY`.

---

### 3. `describe extent` (alias: `ext`)

Inspect a single extent of a stream (by numeric `stream_id` or `stream_name`) and its replica set.

```bash
lsctl describe extent orders-events 3
lsctl describe ext 12 3 -o json
```

---

### 3b. `describe transitions` (aliases: `transition`, `tr`)

Inspect a stream's persisted epoch-transition state machine (newest epoch first): activation (`NotApplicable`/`Pending`/`Ready`/`Superseded`), Phase 2 state (`NotApplicable`/`Pending`/`Committed`), attempts, last error, and the per-transition event timeline. This is the first stop when a creation or failover appears stuck.

```bash
lsctl describe transitions orders-events
lsctl describe transitions 12 --limit 5 -o json
```

---

### 4. `isolate`

Declaratively isolate an Extent Node (`Alive -> Draining` with persisted `drain_mode`: `Planned` or `Panic`), wake Stream Manager's `NodeController` to evacuate active streams asynchronously, and return the node's current `NodeDetail` immediately.

Both `lsctl isolate <NODE_ID_OR_ADDR>` and `lsctl isolate extent-node <NODE_ID_OR_ADDR>` (or `node` / `en`) are accepted. Re-running `isolate` on an already-`Draining` node updates its persisted `drain_mode` idempotently (e.g. escalating `planned -> panic`).

```bash
# Planned evacuation (default): skips under-quorum streams without fencing
lsctl isolate en-1
lsctl isolate extent-node en-1 --wait --timeout 120 --poll-interval-ms 500

# Panic / Spot-reclaim evacuation: actively seals under-quorum streams SealedOnly
# so they flush to S3 immediately, and offloads Primary sealed S3 uploads to a healthy Secondary
lsctl isolate en-1 --mode panic --wait --timeout 60

# Script-friendly JSON output (progress logs go to stderr; JSON goes to stdout)
lsctl -o json isolate en-1 --mode panic --wait --timeout 90
```

| Option | Short | Default | Description |
|---|---|---|---|
| `--mode <MODE>` | `-m` | `planned` | Persisted isolation policy (`NodeDetail.drain_mode`): both `planned` and `panic` evacuate Primaries, evacuate Secondaries when a spare `Alive` node exists, and keep quorum-safe `RF >= 3` Secondaries intact on `N <= RF` clusters for `0 ms` pause. They differ strictly on under-quorum streams (`alive_peers < RF/2 + 1`): `planned` skips them without fencing (preserving writability), while `panic` seals them `SealedOnly` for immediate S3 durability and offloads Primary S3 uploads to all strictly-`Alive` Secondary peers. |
| `--wait` | `-w` | `false` | Pure read-only `DescribeNode` watcher: polls until `NodeDetail::is_drain_complete()` holds (`state == Draining && active_primary_count == 0 && drain_safe == true`), identical for `planned` and `panic`. |
| `--timeout <SECS>` | — | `120` | Maximum seconds to wait when `--wait` is set. |
| `--poll-interval-ms <MS>` | — | `500` | Poll interval in milliseconds when `--wait` is set (minimum `50`). |

**Returned `NodeDetail` status fields:**
- `State`, `Drain Mode`: `Draining` and persisted policy (`Planned` or `Panic`, or `-` when `Alive`/`Dead`).
- `Active Primaries`, `Active Secondaries`: Current-epoch active extents remaining on this node (`NodeController` drains Primaries and evacuable Secondaries asynchronously).
- `Unflushed Sealed S3`, `At-Risk Sealed S3`, `Drain Safe`: Live S3 durability and cluster drain-safety status (`NodeDetail::is_drain_complete()`).

**Exit codes with `--wait`:**
- `0`: `NodeDetail::is_drain_complete()` is `true` (`state == Draining`, `active_primary_count == 0`, `drain_safe == true`) — safe to stop, restart, or release to cloud VM reclamation.
- `1`: Timed out before draining finished, **or** the node transitioned to `Dead` (crashed / force-reclaimed mid-drain) or returned to `Alive` before draining completed.

---

### 5. `unisolate`

Return a `Draining` Extent Node back to `Alive` without restarting the process (idempotent if already `Alive`; rejected if `Dead` or if another active node owns the same address).

```bash
lsctl unisolate en-1
lsctl unisolate extent-node 10.0.0.11:9801
```

---

## Operational Recipes

### Rolling Software Upgrade

```bash
export LS_SM_ADDR="10.0.0.1:9800,10.0.0.2:9800"

# 1. Inspect cluster state before starting
lsctl describe extent-node

# 2. Drain the target ExtentNode and wait until all S3 flushes finish
lsctl isolate en-1 --wait --timeout 120

# 3. Stop/upgrade/restart en-1 (new incarnation_id automatically rejoins as Alive)
systemctl restart extent-node

# 4. Confirm en-1 rejoined as Alive and degraded streams healed back to full RF
lsctl describe extent-node en-1
```

### Cloud Spot / Preemptible VM Reclaim Handler

```bash
#!/usr/bin/env bash
set -euo pipefail

export LS_SM_ADDR="sm-1.internal:9800,sm-2.internal:9800"
NODE_ID="$(hostname)"

# Evacuate streams in panic mode (seals under-quorum streams SealedOnly + offloads
# Primary S3 uploads to a healthy Secondary) and wait within the Spot notice window
if lsctl isolate "${NODE_ID}" --mode panic --wait --timeout 90 --poll-interval-ms 250; then
  echo "Node ${NODE_ID} drained safely; stopping extent-node"
  systemctl stop extent-node
else
  echo "Drain did not complete within window; sending SIGTERM for emergency S3 drain" >&2
  systemctl stop extent-node
fi
```

### Canceling Planned Maintenance

If you isolated a node by mistake or decided to abort maintenance before stopping it:

```bash
lsctl unisolate en-1
```
