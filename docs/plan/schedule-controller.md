# ScheduleController: rebalancing live writes after Extent Node scale-out

**Status: Implemented (default `off`; canary allowlist required for `enforce`).** Baseline: `feat/schedule-controller`. Enable `observe` first to verify telemetry and proposed moves before enabling `enforce` on an allowlisted S3 cohort.

## 1. Decision in brief

Add a low-priority, leader-only `ScheduleController` to Stream Manager (SM). When new Extent Nodes (ENs) join, let normal allocation use them immediately. After a warm-up period, ask a different question: **would placing one existing stream's next epoch on an underused node materially reduce sustained write skew?** If so, use the existing seal-and-new protocol to change exactly one replica placement. Measure the result before moving another stream.

A new EN is a reason to evaluate, not an instruction to seal. A busy but balanced cluster needs capacity, not churn. A single indivisible stream cannot be split by this controller. If there is no safe improving move, report why and do nothing.

| Proposed decision | Reason |
| --- | --- |
| Default `off`; deliver a read-only `observe` mode first | Quantify benefit and transition cost under real traffic before granting mutation authority. |
| Move one current replica to one non-member, retaining its role and the other replicas | A new EN can absorb primary or replication traffic. Bound the blast radius and preserve predictable routing. |
| First execution cohort: full-width `S3` streams, RF ≥ 2, heterogeneous or homogeneous ENs | Each EN reports memory, CPU, NIC bandwidth, and Disk/EBS journal availability so mixed Cloud Spot Instance SKUs are scored by capacity-weighted utilization. |
| Rank by measured write work, not only stream counts | Equal numbers of streams can hide a hot primary. Missing measurements are not zero load. |
| Reuse the epoch gate, quorum resolution, atomic metadata bump, activation and Phase 2 | Do not introduce another route publication, ACK, copy, or replica-consistency protocol. |
| One cluster-wide scheduled move at a time initially | Prevent a joining node from absorbing a wave of new arena allocations and small sealed extents. |

**Not in scope:** live migration of a mutable extent, copying historical extents to the new EN, changing replication factor (RF), broker partition reassignment, splitting records or streams, balancing cold S3 reads, replacing evacuation or failure recovery, or implementing an autoscaler. A scheduled epoch boundary may briefly interrupt appends. The proposal does not assume a zero-latency handoff.

## 2. What already exists and what is missing

| Existing mechanism at the baseline | Implication for scheduling |
| --- | --- |
| [Controller manager](../../components/stream-manager/src/controller/mod.rs) runs leader-fenced liveness, failure/transition repair, drain and capacity passes, with leadership renewal and GC. [StreamController](../../components/stream-manager/src/controller/stream_controller.rs) also drives transition recovery. | Add one optional stage, not a second leader election or an independent source of failover. Recovery and durability work take priority. |
| [Allocator](../../components/stream-manager/src/allocator.rs) scores memory, active extents, write bytes/s and appends/s, adds `0.15` per primary and prefers AZ, placement group and host diversity. It can choose fewer than configured RF for recovery. | Good for new placements, but it does not reconsider healthy existing epochs. Its capped scores and primary-count penalty are not a model of traffic transferred by a particular move. |
| [AllocationSnapshot and SealContext](../../components/stream-manager/src/metadata/types.rs) expose alive nodes, metrics, primary counts and stream-specific seal inputs. [MetadataStore](../../components/stream-manager/src/metadata.rs) dispatches to MySQL and Raft. | Use a snapshot for planning, then fresh authoritative reads for execution. `StreamReplicaRow` stores address and role, not an incarnation token. Do not assume a cross-query snapshot on MySQL. |
| [EN heartbeat](../../components/extent-node/src/stream_manager_client/heartbeat.rs) uses [snapshot_metrics](../../components/extent-node/src/store/mod.rs), aggregating primary and secondary writes. [Progress updates](../../components/extent-node/src/stream_manager_client/updates.rs) carry changed offsets, epoch and extent IDs. | Node totals cannot attribute load to a stream. Offset deltas are not bytes, and a missing progress entry is not proof of idleness. `available_memory_bytes` is host memory, with zero also used for S3 impairment. `ArenaReport.windows` is not free arena capacity. |
| [Seal orchestration](../../components/stream-manager/src/store/seal_advance.rs) has `PlannedEvacuation` (quorum preflight) and `PlannedReexpand` (configured-width preflight); it normally picks successors **after** Phase 1 and can fall back to pre-picked nodes. [HealReplica](../../components/stream-manager/src/store/heal_replica.rs) can preserve an ordered replica list. | Neither generic planned call guarantees destination D, a different placement, or full-width completion. `preserve_replicas` is a precedent, not a validator for a new member. Add a typed scheduling policy at the shared selection point. |
| [StreamGate](../../components/stream-manager/src/store/stream_gate.rs), [seal resolution](../../components/stream-manager/src/store/seal_resolution.rs) and [epoch reconciler](../../components/stream-manager/src/store/epoch_reconciler.rs) already serialize stream mutations, resolve the prefix, register replicas and resume non-terminal transitions. | Reuse those paths. Before metadata commit, there may be a prepared EN but **no** new transition row to sweep. After commit the transition is authoritative, not the scheduler's prediction. |

## 3. Trigger, observations and ownership

### 3.1 Controller lifecycle

1. Add `controller/schedule_controller.rs` under the existing controller manager. Hold per-leadership observation state in the manager, not in the request router. Use the same MySQL lease or Raft leadership and loss signal. On role change, discard the old samples, candidates, timers and cursors; resolve outstanding work before enabling new moves.
2. Gate new planning by a monotonic deadline independent of `controller_interval_ms`. Compare eligible `(node_id, addr, incarnation_id)` sets to detect joins. A join marks the next evaluation due after warm-up; reconnects are not extra credits. Periodic scans also handle gradual traffic shifts and missed notifications. No sealing from a Connect or Heartbeat handler.
3. Run optional planning last, after `reconcile_once_fenced` and due durability/GC work, before renewal is stopped. Do not reuse the earlier liveness snapshot for final placement. Skip new work during startup reconciliation, lease uncertainty, active evacuation, recovery backlog or a failed/over-budget pass. Expose actual backlog flags/counts; a pass that repaired zero streams does not prove there was no pending work.
4. Bound planning time and rows examined. Do not block the next liveness pass on a slow EN: hand at most one admitted operation to a tracked leader-owned worker using the same live leadership checks as the controller. A pass-local `lease_lost` flag alone does not fence a worker that outlives a pass. Bind it to a leadership generation, invalidate it on loss or shutdown, reap the handle, and stop new starts. No detached retry loop. Recovery of already-started work is required even when optional scheduling is paused.

### 3.2 Measure the work that would actually move

**Read-only prototype:** obtain `get_allocation_snapshot()` and summarize counts, skew and stale data. Use [`get_active_streams_on_node`](../../components/stream-manager/src/metadata.rs) only for small fixtures; it returns all matches. Prototype with recorded or synthetic stream loads. Existing telemetry alone must not authorize an automatic move.

**Execution prerequisite:** add a bounded, optional EN load report, negotiated through [the RPC schema](../../components/rpc/flatbuffers/protocol.fbs). Prefer a separate low-priority report or pull for candidate sources over expanding every liveness heartbeat. Include:

- Node identity and incarnation, monotonic sample sequence, actual elapsed interval, cumulative primary and secondary accepted payload bytes, active arena usage/limit, flush backlog/impairment and sustained downstream denials. A fresh explicit zero is valid; a missing field is unknown. Report node totals independently of the stream shortlist.
- For each candidate: stream, epoch, local role, accepted payload bytes across autonomous extent rollovers, operation count, and current extent ID/age/fill. Define bytes identically for primary and forwarded entries, excluding duplicates, rejected appends and headers. Count each replica's local ingest once. Do not equate a forwarded RPC with one producer append. Prefer existing writer-local totals or roll up sealed plus current extents off the hot path; benchmark any new per-append work.
- Cap each report at 64 candidates and 32 KiB: for example, 32 highest sustained rates plus 32 rotating samples to find medium-size streams when the hottest one is too large. Build over bounded pages off the heartbeat path. A shortlisted stream may need a focused follow-up sample; never treat omission as zero. If telemetry is shed, scheduling backs off, not heartbeat or replication.

Accept reports only from the current registration. Bind samples to `(node_id, addr, incarnation_id, report_sequence)` and SM monotonic receive time; do not attribute a delayed report to a replacement at the same address. Reject non-increasing sequence numbers, counter resets, mismatched roles/epochs, gaps beyond freshness, nonpositive intervals or unknown limits. Warm up again after resets. Aggregate normal rollovers within the same epoch; if counters are extent-local, discard cross-extent deltas rather than guessing. Never persist high-frequency samples in Raft/MySQL. Keep fixed-size, expiring caches per node, with no mutex held across I/O.

## 4. Planning one move

### 4.1 Eligibility before scoring

- Require enough fresh samples for all nodes in the comparison pool. Scope v1 to a configured homogeneous capacity pool with an operator-supplied sustainable per-node ingest budget `C` from measurement, not the allocator's normalization constants. If `C` is unknown, report only. Treat a joining EN as a target only after stable registration, fresh measurements and a successful reachability check. Never interpret a first missing sample as an idle target.
- Source and destination must be distinct, strictly `Alive`, non-suspect and not draining, with current incarnation, usable S3 and bounded pressure. Exclude ENs with recent registration failures, sustained replication trouble or unsafe flush backlog. A saturated or failing source belongs to recovery first, not a discretionary seal storm. Skip clusters with too few eligible nodes for a distinct replacement (`N ≤ RF`).
- Require a positive, ready current epoch with an active mutable tail, exactly configured RF contiguous distinct roles, healthy matching replicas, no non-terminal transition for the stream, no repair, drain or deletion in progress, and adequate age and fill. Reject `Epoch(0)`, `SealedOnly`, degraded or quarantined streams. Require fresh evidence for all participating replicas; absent health information is a skip, not presumed success. Reject a stale current extent ID at preflight; ordinary rollovers are not scheduled moves.
- Construct the successor by replacing only the selected role with a node not already in the old set. Validate full RF and no duplicates; compare pairwise same-AZ, same-(AZ,PG) and same-host counts to the current set. Do not increase any collision count. Use the allocator's topology parsing and capability helpers; treat incomplete topology consistently with deployment policy. No soft fallback to suspect nodes for elective placement.
- Check capacity on **all successor nodes**, including the unchanged ones. Estimate incremental active and standby allocations using the actual registration policy, reserve safety headroom and assume the sealed tail remains resident until safe eviction. Do not subtract the old extent from this estimate. Reject if arena usage plus incremental demand exceeds the limit minus margin, if a low free-memory or impairment signal is present, or if the current budget is unknown. These checks are advisory; EN admission remains authoritative.

### 4.2 A deterministic, testable objective

Use 10-second sample windows with a 30-second exponential smoothing time constant. For real elapsed `dt`, the new sample weight is `1 − exp(−dt / 30s)`. Use aligned windows and actual elapsed time for deltas. Define `b[i]` as smoothed local primary plus secondary ingest in MiB/s; `u[i] = b[i] / C`. Do not clamp overload to 1. Define `m = mean(u)` and `V = sum((u[i] − m)^2)`. This models replicated **write ingest**, not NIC egress, CPU or memory. Enforce those resource limits separately; in particular a new primary must have outbound budget for fan-out to `RF − 1` secondaries plus existing read traffic. Reject unknown or insufficient network headroom.

1. Require a sustained high-to-low spread and a minimum source load (defaults in §7). Eligible sources are above the pool mean, targets below it. Prefer adding capacity where the overload is greatest, not exclusively to the newest node. A new node can also get ordinary placements during warm-up.
2. Consider up to four busiest sources, 64 streams per source and eight lightest eligible targets per stream, rotating equal candidates and paging bounded metadata lookups. For each legal pair estimate `w` from that stream's same-role ingest; skip if `w ≤ 0`, `w > b[source]` or samples disagree beyond a configured tolerance. For an RF=3 primary move A→D, B and C retain their work. Do **not** multiply `w` by RF or erase the historical read load from A.
3. Project `b'[source] = b[source] − w`, `b'[target] = b[target] + w`. All other ingest is unchanged. Reject if the projected target exceeds its safety ceiling, the pair's maximum does not fall materially, the global maximum rises, or `V` does not fall. For homogeneous nodes the variance reduction is `2 × (w/C) × (u[source] − u[target] − w/C)`. This avoids swapping an entire hotspot to an idle EN. Permit improvements with a tied cluster maximum.
4. Rank surviving moves by largest reduction in `V`, then larger reduction in pair peak, lower estimated transition cost (less unused tail, less outstanding flush work), better domain spread and fewer projected primaries. Break exact ties by stream ID, role and node ID. Use fixed units and deterministic comparisons. Prefer one bounded move over a batch of speculative placements. After any attempt discard the plan and read new measurements.

### 4.3 Worked scale-out case

Suppose four equal ENs have `C = 100 MiB/s` each. D just joined. Stream 42 at epoch 17 has `[A:primary, B:secondary, C:secondary]` and contributes 32 MiB/s to each. Assume all safety checks pass and remaining traffic comes from other streams.

| Quantity | A | B | C | D |
| --- | ---: | ---: | ---: | ---: |
| Local ingest before (MiB/s) | 90 | 80 | 70 | 0 |
| Predicted change | −32 | 0 | 0 | +32 |
| After `[D, B, C]` at epoch 18 | 58 | 80 | 70 | 32 |

Mean stays at 60 MiB/s. Peak falls from 90 to 80. `V` falls from 0.50 to 0.1288, a reduction of 0.3712. D must additionally sustain roughly 64 MiB/s outbound replication plus overhead and reads. A keeps the sealed prefix and may still upload to S3. Do not expect memory or read load to fall by 32 MiB/s. If A's entire 90 MiB/s came from just one stream, moving it to D would leave `V` unchanged: skip and surface `indivisible_hotspot`. If RF=3 and only A/B/C exist, swapping roles alone does not reduce replicated ingest; defer role-only optimization to a separate policy.

## 5. Executing through seal-and-new

**Separation of responsibilities:** the planner proposes a placement; the store authorizes and executes an epoch change. No planner writes to `stream_replica`, publishes a route, issues raw `RegisterExtent`, or toggles `NodeState`. Do not mark healthy nodes draining or suspect to steer the allocator. Do not modify same-epoch rollover, EN append, ACK or broker routing semantics.

### 5.1 Proposed store contract

Introduce `RebalancePlan` with stream ID, expected epoch, observed tail, ordered old and desired `(role, node_id, addr, incarnation_id)` sets, class/RF, sample generation, leader generation, projected gain and expiry. It is an expiring proposal, not a durable command queue. Introduce a store entry point such as `try_rebalance_epoch(plan)` with explicit `Skipped(reason)`, `Activated(actual)`, `RecoveryRequired(stage)` and `Superseded` results. Record an actual placement mismatch separately from success.

1. **Before fencing:** use `stream_gate.try_acquire(stream_id)`; skip contention instead of waiting behind urgent work. Under the permit re-read `get_seal_context`, current `Advance` and outstanding transitions, node identities, health, load and capacity. Recheck leadership, budget, placement and minimum gain. Reject stale plans without Phase 1. Do not call a wrapper that acquires the same gate again.
2. **Hand off safely:** record the recovery obligation in §5.2. Introduce a typed `PlannedRebalance` policy in the shared locked seal path. Require full configured RF and a verified target before the first prepare. Add a final leadership/identity check immediately before prepare. The old configuration remains authoritative for resolving the committed prefix.
3. **Phase 1:** use existing `SealExtentNodePrepare`, primary continuity and ordinary secondary quorum fallback. Reconcile autonomous predecessors, timestamps, end offset and producer state from the established resolution path, not from telemetry. Accept only `NormalQuorum` with `data_loss = false`. Explicitly exclude force repair **and** automatic all-unknown resolution: `allow_data_loss = false` alone does not rule out `AutoAllUnknownStream` in today's resolver. Never authorize data loss for balancing.
4. **Select successor after prepare:** re-read fresh eligibility and exclude all failed addresses. Use the proposed exact list only if it still passes the allocator invariants. If it is unsafe, abandon the preferred placement, not the fenced stream. Prefer a valid full-RF successor, including the old membership if safe. If that is impossible, hand off to ordinary availability recovery under its existing quorum rules. Never intentionally start a degraded move or use stale fallback nodes to force D into the set. Record any recovery placement as such, not as scheduler success.
5. **Commit and activate:** reuse `bump_epoch_and_seal_allocate` with `expected_epoch` and `InitialActivation::Pending`. Persist the authoritative prefix, bootstrap (including trim, timestamp floor and producer state), ordered replicas and normal `Advance` transition atomically. Extend the scheduled commit with atomic identity/state checks for desired nodes in both backends; if validation fails, retry selection for recovery under the same expected epoch, not a blind bump. Use `drive_transition_locked` and normal registration/readiness and Phase 2 delivery. Do not advertise a pending successor. Do not delete or redirect reads of old extents.
6. **Verify:** compare the winning epoch and full ordered membership with the plan. Require matching successor, `Ready`, and terminal Phase 2 before counting a completed scheduled move. A CAS loser, `already_advanced`, supersession, fallback, or a different winning membership is not a successful move. Record completion separately from measured improvement. Re-sample actual utilization after settling; never undo a move automatically just because a single window deviates.

### 5.2 Crash boundary and recovery obligation — review blocker

[EN prepare](../../components/extent-node/src/store/seal.rs) calls `mark_epoch_sealed` before replying. The SM writes the new `Advance` transition later. A crash, timeout or lost lease between these events can leave a fenced, otherwise healthy stream with no successor row. Do not assume the ordinary non-terminal transition sweep can see it. A client retry may repair it, but idle streams cannot depend on one.

**Recommendation:** unless an existing guaranteed recovery path is demonstrated by fault injection, persist one small cluster-wide `ScheduledSealIntent` before the first prepare. This is a recovery marker, not another epoch state machine or a queue of future placements.

- Claim the single slot with a backend conditional write under the current leadership fence and stream epoch. Store a unique attempt ID, stream, expected epoch, intended membership and incarnations, trigger, start time and leader generation. Treat a committed marker as permission to finish **one** seal even if the leader dies before transmitting prepare. Never expire it on a timer. Final validation may cancel it conditionally only when the owner knows no prepare was sent.
- On startup and subsequent reconciliation, **before new optional moves**, resolve the marker under the same stream gate. If epoch E is still current, retry normal zero-loss resolution for E idempotently, revalidating membership and discarding stale placement preferences. If a successor already exists, adopt the winning transition and never start E+2 for that intent. For a deleted stream, verify deletion and clear conditionally; never recreate it. A failed resolution retains the marker, backs off and alerts. Other streams' mandatory recovery must continue.
- Clear by attempt ID only after the winning transition is safely handed off and terminal, or deletion is confirmed. Re-read on ambiguous writes. Prevent stale leaders from claiming, committing or clearing another owner's operation. Require transactional leadership/epoch checks for MySQL and deterministic command validation plus snapshot support for Raft; a local lease boolean is not a durable fence. Test both. An unresolved marker blocks further discretionary work, not recovery.
- Resolve the marker even with scheduling `off` or `observe`. Before rolling back to an older binary, disable starts and verify the slot is empty. Do not deploy mutation support on mixed SM versions unable to recover the marker. If reviewers choose no new metadata, proving equivalent takeover without client traffic is a prerequisite, not a follow-up.

## 6. Failure and storage-class policy

| Event | Required behavior |
| --- | --- |
| New node flaps, stale samples, target starts draining, stream gate busy, role or epoch changes before prepare | Skip; no fence, no epoch bump, no suspect marking for a policy refusal. Replan from fresh input. |
| Target disappears or changes incarnation after prepare | Revalidate, reject the stale preferred list and prioritize a writable, safe successor. No rollback to writes on the sealed epoch. |
| Leadership loss or timeout with uncertain prepare/commit | Stop optional starts. New leader resolves the marker and inspects the winning epoch. Do not cancel the transition merely because a planning deadline expired. |
| Registration fails or Phase 2 is pending | Preserve existing transition retries and supersession. Never send a second discretionary seal to fix a pending registration. Track stuck age and pause scheduling. |
| Client seal, drain, `HealReplica`, delete or ordinary rollover races | Gate plus `expected_epoch` is authoritative. Skip stale membership, respect the winner, reconcile any autonomous predecessors using the seal response. |
| All replicas unknown or no provable quorum | No scheduler-authorized truncation, force repair or metadata-floor resolution. Alert, leave explicit recovery to existing policy/operators and keep the unresolved work visible. |

**Storage classes are not interchangeable.** For `S3`, the previous replicas must continue serving the unflushed prefix and participating in existing upload/commit handling. A scheduled seal creates an extra object and can increase read amplification. For `Memory`, an early boundary consumes part of the extent-count retention window and can advance the earliest readable offset; old RAM is not transferred. Require an explicit retention policy and tests against [Memory retention](memory-retention.md) before opting in. For `JournalS3`, require a healthy `journal_enabled` successor primary, journal headroom, replay/flush continuity and [RPO](journal-s3-rpo.md) tests. For RF=1 require dedicated source-loss, retained-read and Phase 2 tests. These exclusions apply to scheduling only, not normal allocation or recovery.

## 7. Guardrails, operation and visibility

Add a validated, defaulted scheduling subsection to [`StreamManagerConfig`](../../components/common/src/config.rs). Values below are starting points for experiments, not measured defaults. Configure all SMs consistently. Fail invalid `enforce` configuration at startup rather than silently weakening constraints.

| Proposed setting | Starting value or rule |
| --- | --- |
| `mode` | `off` / `observe` / `enforce`; default `off`. In observe, no new intents, prepare, placement writes or epoch bumps. |
| Evaluation and freshness | Every 10 s; 60 s stable join/leader warm-up and at least 3 distinct fresh windows. Expire samples after 2 missed periods and a plan after 1 period. Do not count the same sample twice. |
| Start / stop | Start when the highest utilization ≥ 60% and spread ≥ 25 percentage points for 3 consecutive windows. Stop when spread ≤ 12 points, the peak falls below 50%, or no safe improving move exists. Reset evidence after a move or membership change. |
| Minimum benefit | Reduce the selected pair's maximum by ≥ 5 percentage points; projected target ≤ 75%; projected arena and outbound usage ≤ 80% of their respective budgets. Ingest and network budgets must be explicit; use measured outbound traffic including reads. |
| Stream protection | Current epoch ≥ 10 min old; nonempty tail ≥ 25% filled; no stream moved again for 30 min. Check recent durable `Advance` creation age even after leader changes. Avoid tiny tails; later evaluate scheduling at a natural boundary rather than weakening this gate. |
| Cluster budget | One outstanding intent, ≥ 60 s between starts, ≥ 120 s before reusing a source or destination, ≥ 3 fresh windows after completion. Include failed starts; no accumulated burst tokens. On takeover, wait at least the longest lost node/cluster cooldown before starting again. |
| Cost / brakes | Planning ≤ 100 ms per evaluation, ≤ 256 candidate stream rows in bounded batches, ≤ 2,048 projected pairs. Back off failed elective attempts exponentially, cap at 15 min. Pause new starts after two failures or a stuck transition; require a healthy observation period and operator acknowledgement for safety alerts. |

**Stop switch:** changing to `off` stops future starts, not recovery. Recheck mode before claiming work. Provide a safe pause path across leadership changes (cluster-wide configuration rollout or a shared administrative switch; agree before enforce). Do not auto-reverse a handoff. Compare dry-run vs actual outcomes after a quiet period; if two consecutive moves fail to improve sustained skew under stable input, pause instead of continuing to churn.

**Observability:** expose proposed `sm_schedule_evaluations_total`, `sm_schedule_skips_total{reason}`, `sm_schedule_attempts_total{result,role}`, `sm_schedule_inflight`, `sm_schedule_intent_age_seconds`, `sm_schedule_spread`, `sm_schedule_move_seconds` and observation coverage. Use bounded reason codes such as `warming`, `stale`, `busy`, `recovery`, `unsupported`, `topology`, `headroom`, `cooldown`, `indivisible_hotspot`, `no_gain`. Separate planned, skipped, prepared, activated, terminal and improved outcomes. Use sampled structured logs for per-stream details: attempt ID, old/new epoch and ordered identities, load window, predicted and observed change, rejection reason, duration, winner and fallback. Never use stream IDs or addresses as unbounded metric labels. Do not log payloads.

## 8. Implementation sequence after approval

| Change set | Work and review boundary | Exit criterion |
| --- | --- | --- |
| A. Model and simulation | Add pure `controller/schedule_controller` planning types, deterministic scoring and fixtures. Factor topology checks from `allocator.rs` without changing ordinary allocation. | Replaying a fixed snapshot produces the same decision and rejection reason. No RPC or metadata mutations. |
| B. Telemetry and shadow mode | Add negotiated, bounded reporting in EN, RPC and SM; page candidate metadata for both backends. Wire config, metrics and low-priority leader evaluation. Instrument controller and heartbeat cost. | `off` preserves baseline behavior. `observe` predicts legal moves and consumes no seal or registration RPCs. Demonstrate that measured data matches real traffic. |
| C. Recovery and targeted execution | Review the pre-commit recovery proof first. Implement the agreed MySQL/Raft recovery obligation and takeover, then the gated store entry point and successor policy in `store/seal_advance.rs`, `store/seal_resolution.rs` and `store/epoch_reconciler.rs`. Keep enforcement disabled. | Fault tests show zero lost acknowledged data and recovery with no additional client traffic. All existing failover, drain, re-expansion and repair paths retain their behavior. |
| D. Canary | Admit one allowlisted S3 cohort with one worker. Compare against identical `off` runs and monitor at least one cooldown cycle. Pause on safety or performance regression. | Review results against §9 before widening the cohort. No automatic opt-in for other storage classes. |
| E. Extensions, separate decisions | Heterogeneous capacity, role-only moves when `N = RF`, read/CPU-aware objectives, Memory, JournalS3, RF=1, parallel disjoint moves or operator-directed placement. | Each needs its own workload model, safety tests and rollout approval. |

## 9. Validation and proposed acceptance gates

**Planner and controller tests:** use an injected monotonic clock. Test sustained skew versus short bursts, repeated reports versus distinct windows, same-address new incarnation, missing topology, equal scores, rolling extents, zero traffic, no eligible destination, a giant indivisible stream, unknown network or arena limits, caps, backoff, cooldown and stop/start hysteresis. Property checks: every proposed set is unique, full-width and role-contiguous; unaffected roles stay unchanged; no fault-domain regression; predicted total ingest conserved; approved score strictly improves. Verify no full inventory scan or per-stream query loop on an idle tick.

**Store, parity and fault tests:** extend `components/stream-manager/src/store/tests.rs`, `tests/failover_and_readiness`, `tests/node_isolation`, `tests/multi_sm_failover.rs` and `tests/raft_multi_sm_failover.rs`. Exercise both metadata backends. Race two leaders, client-driven seals, `HealReplica`, deletion, registration reuse and drain. Inject death before prepare, after EN prepare but before metadata write, at `seal.after-commit`, on registration failure, and before Phase 2 ACK. Test a disabled successor leader recovering a previously started operation. Verify at most one winning advance from E, no hidden route publication, no duplicate scheduled bump, no premature trim or missing old tail, and eventual terminal state after a viable quorum returns. Assert a stale leadership generation cannot claim, publish or clear another generation's marker.

**Scale-out experiment:** run three equally provisioned ENs with at least 30 S3 streams at RF=3 and sustained, deliberately uneven rates. Add a fourth EN without creating new streams. Repeat with RF=2, different domain layouts, a flapping fourth node, an unavailable S3 backend, and an already balanced low-load control. Keep per-stream offered load fixed for comparisons. Record per-EN ingress/egress, per-role traffic, append and fetch p50/p99, time to first useful move, epoch count, sealed size, flush backlog, memory high-water, SM pass duration and EN report cost. Use idempotent writes with sequence IDs; read across every boundary and verify the acknowledged prefix, duplicate offsets, timestamps, ordering and retry behavior. Include the Kafka producer and consumer route-refresh path.

| Gate | Proposed pass condition |
| --- | --- |
| Safety (mandatory) | Zero scheduler-authorized data loss, invalid placements, premature `Ready` routes or duplicate acknowledged records; every approved move resolves to exactly one verified outcome. |
| Restraint | No discretionary seals in `off`, `observe`, balanced, insufficient-capacity or stale-data cases. No reversal inside cooldown. Mandatory recovery is never charged to the elective budget. |
| Benefit | On a feasible, stable 3→4 fixture, D receives live traffic without stream creation, first useful move within 5 min of eligibility, and ≥ 25% reduction in `V` within 15 min relative to the pre-move four-node baseline. If not feasible, prove why and expect no churn. |
| Cost | Proposed initial gate: ≥ 95% of baseline sustained throughput, ≤ 10% steady-state append p99 regression, zero final delivery failures, no missed liveness deadlines. Separately agree a handoff interruption SLO and small-object/flush budgets before canary; averages cannot hide pauses. |

## 10. Decisions needed for consensus

1. **Scope:** agree on S3 RF≥2 first and both role-preserving moves, or require Memory/JournalS3/RF=1 in the first release? What retention reduction, if any, is acceptable for Memory?
2. **Telemetry:** approve bounded per-role reports, required EN budget fields and a homogeneous write-ingest objective? If protocol changes are deferred, restrict the first delivery to advisory count/skew reporting.
3. **Safety:** is there a proven existing mechanism that recovers a prepared stream before metadata commit, even without clients? Otherwise approve the single durable intent, both backend fences and takeover tests. This blocks enforcement.
4. **Recovery versus placement:** approve abandoning the desired destination after fencing rather than sacrificing availability for balance. Decide who owns escalation when no normal quorum is provable.
5. **Operations:** agree on who can enable/pause scheduling, the initial allowlist, thresholds, per-stream interruption SLO and rollback procedure. Decide whether periodic balancing after warm-up is desirable or starts should be limited to a bounded scale-out window.

**Recommended review outcome:** approve A–B independently of C–D. Collect shadow evidence first. Do not enable scheduled seal-and-new until the recovery proof, telemetry budget and operational limits are accepted.
