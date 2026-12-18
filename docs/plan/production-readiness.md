# Lake Stream production readiness: recovery review

**18 December 2026 — Local recovery passed. Production sign-off remains open.**

The review covered `docs/testing/`, `scripts/test_harness/`, the failover and chaos benchmarks, and local integration tests. The tests used embedded Raft, local journal files and a `file://` object store. No remote workloads or destructive cluster experiments were run. These results do not establish behavior under physical host power loss, permanent journal disk loss or a recovery-time SLA.

## Recovery with incomplete replica sets

The distributed [JournalS3 cases J1–J3](../testing/sla.md#6-journals3-rpo--0-suite-j1j3) deliberately avoid rollover and wait for every node to return. Two additional RF=3 tests in `tests/journal_s3_durability.rs` attempt to seal before the final replica returns. Both withhold rollover notifications: StreamManager knows only E1, but clients have received 37 acknowledgments spanning E1–E3.

| Replicas available after the outage | Required and observed outcome |
|---|---|
| Journal primary and one empty secondary | Seal refused. An unreachable secondary is not an affirmative `UnknownStream` response. |
| Both empty secondaries, journal primary offline | Seal refused. The manager cannot truncate to its stale E1 metadata. |
| Last replica returns, in either order | Recovery succeeds. Reads by object key match all 37 offsets and payloads. The next append uses E4 at offset 37. |

Both partial-restart cases wait for fresh, journal-enabled node incarnations. Each refusal must leave the epoch, extent ID, mutable state, tail offset and empty object store unchanged. A fresh read cache prevents replayed RAM from masking a missing upload.

## Evidence required for a pass

- **JournalS3 SLA:** Require the configured replication factor and storage class, three streams, 384 pre-outage ACKs, 15 post-recovery appends and 399 verified ACKs. Require zero missing ACKs, corruption and gaps. The benchmark checks each stream's flush; the harness also requires `sealed >= flushed >= 3`.
- **[Chaos verification](../testing/chaos-testing.md):** Require nonempty metadata and a positive unique ACK count matching both sides of `verified_acked`. Reject missing integrity counters, duplicate summaries, conflicting verdicts, gaps, corruption, missing ACKs and conflicting payloads at the same acknowledged offset. K1 and R1 must report successful live reads with records. Flush counts alone do not prove that cold objects are readable.

## Local verification

Run from the repository root on Linux with `io_uring` and direct I/O support.

| Command | Review result |
|---|---|
| `cargo test --locked --test journal_s3_durability` | 8/8 passed in three consecutive full runs |
| `cargo test --locked --test stream_force_seal_repair` | 6/6 passed |
| `python3 -B -m unittest discover -s scripts/test_harness/tests` | 29/29 passed |

The Python suite includes synthetic benchmark output and dry runs. These checks validate the harness, not a live cluster.

## Remaining release checks

- [ ] **Distributed recovery:** Run J1–J3 against both MySQL and Raft with the candidate build and remote object storage. Reproduce both staggered restarts separately on an isolated cluster. Retain per-stream offset ranges, object checks and fresh incarnation evidence.
- [ ] **Repeated interruption:** Restart again between sealing and upload completion, then restore storage. Require exact cold reads, eventual journal reclamation, no offset reuse and no manual force repair.
- [ ] **Control plane:** Change Raft leadership during recovery and retry the seal. Require one committed successor and no duplicate or missing extents.
- [ ] **Capacity:** Compare sustained mixed traffic and skewed stream density against the release baseline. Check tail latency, throughput, errors and memory. Inspect raw counts: the density gate permits partial stream creation, and the pipeline gate does not require zero errors.
- [ ] **CI hygiene:** Replace hardcoded test credentials in the Rust workflow with scoped test credentials supplied through the environment.
