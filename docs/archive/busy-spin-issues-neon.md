# Code Review Issues: Commits Since `90ccfca772be66da15ab6537190af315cd441bce`

Reviewed commits on `fix/busy-spin`:
- `29958bff50865e50edcacd91a7e7acde415b6b86` — `fix(extent-node): busy-spin the follower drain until the reserved push arrives`
- `13d3cfa638354bcd77096402771e5b6a452c6270` — `fix(extent-node): busy-spin abandoned-queue recovery until the reserved push arrives`
- `0280e1513efd4a7df835c8ba26b200c110d4e131` — `test: run in-process extent-node tests on at least two workers`
- `6e3f7ffc45d23dff05e68b420efc53eaf07037b7` — `fix(extent-node): clear AckQueue borrow flag before publishing in_flight 0`

---

## Critical

### 1. `_relax_v311_connect_timeout` breaks Python private-attribute name mangling (`__receiver`)

- **Commit:** `6e3f7ffc45d23dff05e68b420efc53eaf07037b7`
- **Location:** `tests/mqtt_interop/run_paho_interop.py:53-76`

#### Problem

`_relax_v311_connect_timeout` extracts `v311.Client.connect` via `inspect.getsource`, dedents it, replaces `self.sock.settimeout(.5)`, and executes `exec(src, ns)` at **top-level module scope** (outside a `class Client:` block):

```python
src = textwrap.dedent(inspect.getsource(v311.Client.connect))
old = "self.sock.settimeout(.5)"
if old not in src:
    raise RuntimeError(
        "Paho v311 Client.connect() no longer sets a 0.5s socket timeout"
    )
src = src.replace(old, f"self.sock.settimeout({timeout_s})", 1)
ns = dict(v311.__dict__)
exec(src, ns)
v311.Client.connect = ns["connect"]
```

In `tests/paho_mqtt_testing/interoperability/mqtt/clients/V311/main.py`, `Client` uses the double-underscore private attribute `self.__receiver` (lines 70, 81, 85, 136–141, 174, 182–221). Python only name-mangles `__receiver` to `_Client__receiver` when the function is compiled inside a `class Client:` body. Compiling the dedented function at module scope produces bytecode referencing literal `'__receiver'` instead of `'_Client__receiver'`:

- **`cleansession=True`**: `connect()` sets `self.__receiver = internal.Receivers(self.sock)`, leaving `self._Client__receiver` as `None`. Subsequent `subscribe()`, `publish()`, `receive()`, `pause()`, and `resume()` immediately raise `AttributeError: 'NoneType' object has no attribute ...`, and `disconnect()` skips receiver thread teardown because `if self._Client__receiver:` is falsy.
- **`cleansession=False`**: `connect()` itself immediately crashes on `if self.cleansession or self.__receiver == None:` with `AttributeError: 'Client' object has no attribute '__receiver'`.

#### Verification

Inspecting `co_names` after calling `_relax_v311_connect_timeout(2.0)` confirms:
- `v311.Client.__init__.__code__.co_names` contains `'_Client__receiver'`
- Patched `v311.Client.connect.__code__.co_names` contains `'__receiver'`

#### Recommended Fix

Compile the patched method inside a `class Client:` wrapper so Python applies the exact same name mangling:

```python
wrapped = "class Client:\n" + textwrap.indent(src, "    ")
ns = dict(v311.__dict__)
exec(wrapped, ns)
v311.Client.connect = ns["Client"].connect
```

---

## Medium

### 2. Unbounded tight `std::hint::spin_loop()` without OS-thread yield backoff

- **Commits:** `29958bff50865e50edcacd91a7e7acde415b6b86`, `13d3cfa638354bcd77096402771e5b6a452c6270`
- **Locations:**
  - `components/extent-node/src/store/append/drain.rs:106-114`
  - `components/extent-node/src/stream/pipeline.rs:610-619`

#### Problem

Replacing `tokio::task::yield_now().await` resolves the Tokio `context::defer` starvation bug where a busy worker never parks and never flushes deferred wakes. However, both loops now spin indefinitely using only `std::hint::spin_loop()` with no `std::thread::yield_now()` backoff:

- If a follower OS thread is preempted by the OS scheduler between `in_flight.fetch_add(delta)` and `crossbeam_channel::Sender::send(...)` (which can also allocate a new channel segment block), the leader thread burns 100% CPU for its entire OS scheduling quantum without yielding, actively delaying the preempted follower from completing the send.
- On oversubscribed environments (e.g., 2-vCPU CI runners running multiple in-process extent nodes + broker + stream manager + MySQL, or 1-vCPU containers where `worker_threads = 2` is forced), this causes CPU starvation and tail-latency spikes.

In contrast, `AckQueue::acquire_drainer_spin` (`components/extent-node/src/ack_queue.rs:291-304`) and the non-Tokio fallback in `fail_abandoned_queue` (`components/extent-node/src/stream/pipeline.rs:645`) already back off to `std::thread::yield_now()`.

#### Recommended Fix

Use bounded spin-then-yield backoff matching `AckQueue::acquire_drainer_spin` (which never touches Tokio's `context::defer`):

```rust
let mut spins = 0u32;
// Inside the `in_flight > 0` empty-channel branch:
spins = spins.wrapping_add(1);
if spins < 64 {
    std::hint::spin_loop();
} else {
    std::thread::yield_now();
}
```

---

## Minor / Observations

### 3. `AckQueue::try_release_or_continue` unwind ordering and test assertion coverage

- **Commit:** `6e3f7ffc45d23dff05e68b420efc53eaf07037b7`
- **Locations:**
  - `components/extent-node/src/ack_queue.rs:193-204`
  - `components/extent-node/src/ack_queue/tests.rs:161-177`

#### Details

The core fix (clearing `consumer_borrowed` before `drainer_in_flight.fetch_sub(..., Ordering::AcqRel)`) is memory-ordering sound: `drainer_in_flight > 0` prevents any other thread from winning `compare_exchange(0, 1, Acquire, ...)` or seeing `prev == 0` in `fetch_add(1, AcqRel)` until after `fetch_sub`, whose Release synchronizes-with the next acquirer's Acquire.

Two small improvements:
1. In the `remaining > 0` branch of `try_release_or_continue`, assign `self.claimed = remaining` *before* `debug_assert!(!already, ...)` so that even in a hypothetical panic unwind, `DrainerGuard::drop` decrements `remaining` rather than the stale `self.claimed`.
2. In `concurrent_drainers_do_not_double_borrow_the_consumer`, assert `assert_eq!(aq.quorum_offset(), Some(19_998));` after joining all threads to also confirm no watermark updates were lost across concurrent handoffs (secondary 0 reaches even `19_998`, secondary 1 reaches odd `19_999`, `required_acks = 2`).

---

### 4. Dead `async` state machine in `drain_follower_jobs_on_stream`

- **Commits:** `29958bff50865e50edcacd91a7e7acde415b6b86`, `13d3cfa638354bcd77096402771e5b6a452c6270`
- **Locations:**
  - `components/extent-node/src/store/append/drain.rs:84`
  - `components/extent-node/src/stream/pipeline.rs:591`

#### Details

Neither `drain_follower_jobs_on_stream` nor the spawned task body in `fail_abandoned_queue` contains any `.await` points anymore. Keeping `drain_follower_jobs_on_stream` as `async fn` generates an unnecessary zero-suspension future state machine across its ~14 hot-path call sites (`append`, `forward`, `register`, `submit_stream_op_inline`). Converting it to a regular synchronous `fn` is a clean follow-up.

---

### 5. 39 multi-node integration tests capped from `flavor = "multi_thread"` to `worker_threads = 2`

- **Commit:** `0280e1513efd4a7df835c8ba26b200c110d4e131`
- **Locations:** 39 tests across `tests/failover_and_readiness/*`, `tests/node_isolation/*`, `tests/s3_flush/*`, `tests/stream_management.rs`, `tests/cluster_and_atomicity.rs`, `tests/multi_sm_failover.rs`, `tests/timestamp_lookup/*`

#### Details

While setting an explicit minimum avoids `worker_threads = 1` on single-core machines, replacing bare `#[tokio::test(flavor = "multi_thread")]` with `worker_threads = 2` caps concurrency to 2 worker threads even on multi-core hosts for tests that run 3–6 in-process `ExtentNode` instances alongside Stream Manager and clients. Combined with the tight `spin_loop()` in issue #2, this increases worker contention and slows multi-node tests on multi-core machines. Consider `worker_threads = 4` (matching `tests/kafka/*` and `tests/mqtt_interop.rs`) for multi-node cluster tests, especially once `std::thread::yield_now()` backoff is added.
