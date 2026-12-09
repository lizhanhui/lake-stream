# Unsafe Audit, Soundness Fixes, and Safe-Rust Replacement Plan

## Audit Summary (All 31 `unsafe` Sites Across 9 Files)

Every `unsafe` site in the repository lives in either `components/extent-node/src/extent*` (26 sites) or integration test helpers (5 `std::env::set_var` sites). The audit identified **3 real soundness/UB bugs**, **1 unnecessary `unsafe` layout transmutation**, **10 undocumented `unsafe` blocks**, and **1 justified low-level primitive** (the demand-paged lock-free zero-copy arena).

| Location | Current `unsafe` Count | Audit Finding | Plan Action |
|---|---:|---|---|
| `components/extent-node/src/extent.rs` (`ArenaBuffer`, `OwnedArenaSlice`, `Extent` `Send`/`Sync`, `alloc`/`dealloc`, `from_raw_parts`) | 7 | **Critical UB** in `arena_as_bytes()` (`OwnedArenaSlice` spans uninitialized & concurrently-written `0..capacity`) + **`Relaxed` `Arc::strong_count` race** in `can_recycle()` / unguarded `reset()` | Encapsulate in `components/extent-node/src/extent/arena.rs`, bound `OwnedArenaSlice` strictly to `<= committed_bytes`, enforce `Arc::get_mut` (`Acquire`), document all `SAFETY:` proofs |
| `extent.rs` + `extent/write.rs` + `extent/read_and_seal.rs` (`hasher: UnsafeCell<crc32fast::Hasher>` & unsynchronized `pub fn (&self)` writers) | 8 | **High Unsoundness**: `pub fn append(&self)` / `append_entry(&self)` mutate `*mut u8` and `UnsafeCell<Hasher>` without a lock on a `Sync` type; `seal(None)` races on `(*self.hasher.get()).clone()` | **Replace with 100% safe Rust** (`writer_lock: parking_lot::Mutex<crc32fast::Hasher>`), eliminating all 8 `UnsafeCell` `unsafe` blocks |
| `components/extent-node/src/extent/index.rs` (`zeroed_atomic_u64_pair_slice`) | 1 | **Unnecessary `unsafe`**: `Box::into_raw` / `Box::from_raw` cast of a `#[repr(Rust)]` tuple `(AtomicU64, AtomicU64)` on the cold allocation path | **Replace with 100% safe Rust** (`(0..slots).map(...)`) |
| `extent/write.rs` + `extent/read_and_seal.rs` (scattered raw pointer math) | 10 | Missing `// SAFETY:` comments on 10/11 blocks; raw pointer math duplicated outside `ArenaBuffer` | Route through encapsulated `ArenaBuffer` methods (`write_bytes_at`, `committed_slice`, `committed_owned_slice`) with explicit bounds assertions and `// SAFETY:` comments |
| `tests/{s3_flush,timestamp_lookup,node_isolation}/*` (`std::env::set_var`) | 5 | **POSIX `setenv`/`getenv` data race UB**: `shutdown_and_rolling_restart.rs` calls `std::env::set_var` while Tokio, `StreamManager`, and `ExtentNode` threads are already running | **Replace with 100% safe Rust** via explicit optional `s3_endpoint` / `s3_region` fields on `ExtentNodeConfig` |

**Total reduction:** **31 `unsafe` sites across 9 files -> 6 minimal, isolated, documented primitives in 1 file (`components/extent-node/src/extent/arena.rs`)**.

---

## Detailed Soundness Findings

1. **Critical UB — Uninitialized & concurrently-written `&[u8]` in `OwnedArenaSlice`** (`components/extent-node/src/extent/read_and_seal.rs` `arena_as_bytes`, `components/extent-node/src/extent.rs` `OwnedArenaSlice::deref`):
   - `Extent::with_capacity_and_budget` allocates uninitialized memory via `std::alloc::alloc`, yet `arena_as_bytes()` creates an `OwnedArenaSlice` spanning `0..arena.capacity` (up to 256 MiB) rather than `0..committed_bytes`.
   - `Bytes::from_owner` immediately calls `OwnedArenaSlice::deref()`, materializing `&[u8]` via `std::slice::from_raw_parts(self.ptr, capacity)` over **uninitialized bytes** AND bytes **concurrently mutated** by the writer thread via `copy_nonoverlapping` — violating both `u8` initialization validity and Rust's shared-reference aliasing rules.
2. **High Unsoundness — Unsynchronized `UnsafeCell<crc32fast::Hasher>` & `pub fn (&self)` writes** (`extent.rs`, `extent/write.rs`, `extent/read_and_seal.rs`):
   - `Extent` implements `Sync`, yet `pub fn append(&self)` / `pub fn append_entry(&self)` mutate `*mut u8` and `UnsafeCell<Hasher>` with zero synchronization (relying only on a doc comment).
   - `pub fn seal(&self, None)` invokes `finalize_crc32()` -> `(*self.hasher.get()).clone()` without holding a lock, racing with concurrent writers.
   - `Extent::can_recycle()` checks `Arc::strong_count(&self.arena) == 1` (`Ordering::Relaxed`, lacking an `Acquire` happens-before edge with the last dropping reader), and `pub fn reset(&mut self)` does not assert exclusive `ArenaBuffer` ownership (`Arc::get_mut`), allowing safe callers to overwrite live `Bytes` slices.
3. **Medium — Unnecessary `#[repr(Rust)]` tuple cast** (`components/extent-node/src/extent/index.rs:23`):
   - `zeroed_atomic_u64_pair_slice` casts `Box<[[u64; 2]]>` to `Box<[(AtomicU64, AtomicU64)]>` on the cold extent-allocation path.
4. **Medium — Multi-threaded POSIX `setenv`/`getenv` UB in tests** (`tests/s3_flush/shutdown_and_rolling_restart.rs`, `tests/s3_flush/helpers.rs`, `tests/timestamp_lookup/helpers.rs`, `tests/node_isolation/helpers.rs`):
   - `shutdown_and_rolling_restart.rs` calls `unsafe { std::env::set_var("AWS_ENDPOINT_URL", ...) }` while multi-threaded Tokio worker threads and `StreamManager` / `ExtentNode` background tasks are active.

---

## Architecture After Hardening

```mermaid
flowchart LR
    subgraph safeLayer [100% Safe Rust]
        Index["SparseExtentIndex\n(safe Box<[(AtomicU64, AtomicU64)]>)"]
        Writer["ExtentWriterState\nparking_lot::Mutex<crc32fast::Hasher>"]
        RW["extent/write.rs & read_and_seal.rs\n(zero raw pointer math)"]
        Tests["tests/*\n(ExtentNodeConfig.s3_endpoint / s3_region)"]
    end

    subgraph arenaMod [Encapsulated unsafe boundary: extent/arena.rs]
        Alloc["ArenaBuffer\n(alloc / dealloc / write_bytes_at)"]
        Slice["OwnedArenaSlice\n(strictly bounded <= committed_bytes)"]
        Recycle["is_exclusively_owned\n(Arc::get_mut Acquire fence)"]
    end

    RW --> Writer
    RW --> Index
    RW -->|"write under writer_lock"| Alloc
    RW -->|"Acquire committed_bytes"| Slice
    RW -->|"exclusive &mut Extent"| Recycle
```

---

## Implementation Steps

### 1. Encapsulate Sound Lock-Free Arena in `components/extent-node/src/extent/arena.rs`
- Create `components/extent-node/src/extent/arena.rs` owning `ArenaBuffer` and `OwnedArenaSlice` with explicit `// SAFETY:` proofs on every `unsafe` block and `unsafe impl`:
  - `ArenaBuffer::allocate(capacity: u32) -> Arc<Self>`: validates `capacity >= MIN_ENTRY_SIZE` and allocates with `Layout::from_size_align(capacity as usize, 8)`.
  - `ArenaBuffer::write_bytes_at(&self, offset: usize, src: &[u8])` (`unsafe fn` requiring exclusive writer lock, `offset >= committed_bytes`, and `offset + src.len() <= capacity`, asserting bounds).
  - `ArenaBuffer::committed_slice(&self, committed_len: usize) -> &[u8]` (`unsafe fn` requiring `Acquire` load of `committed_bytes >= committed_len` and `committed_len <= capacity`).
  - `ArenaBuffer::committed_owned_slice(this: &Arc<Self>, start: usize, len: usize, committed_len: usize) -> Bytes` (`unsafe fn` asserting `start + len <= committed_len <= this.capacity`): constructs `OwnedArenaSlice` pointing strictly to `[start..start + len)` so `deref()` never covers uninitialized or concurrently-written bytes.
  - `ArenaBuffer::is_exclusively_owned(this: &mut Arc<Self>) -> bool` using `Arc::get_mut(this).is_some()` (establishes `Acquire` synchronization with the last dropping reader's `Release` decrement).
- Update `components/extent-node/src/extent.rs` and `components/extent-node/src/stream/inner.rs`:
  - `Extent::can_recycle(&mut self) -> bool` uses `ArenaBuffer::is_exclusively_owned(&mut self.arena)`.
  - `Extent::reset(&mut self, ...)` asserts `ArenaBuffer::is_exclusively_owned(&mut self.arena)` so reusing an arena while any reader `Bytes` is still alive is impossible.

### 2. Replace `UnsafeCell<crc32fast::Hasher>` & Unsynchronized Writers with Safe `parking_lot::Mutex`
- In `components/extent-node/src/extent.rs`:
  - Replace `replication_lock: std::sync::Mutex<()>` and `hasher: UnsafeCell<crc32fast::Hasher>` with `writer_lock: parking_lot::Mutex<crc32fast::Hasher>` (~5–8 ns uncontended lock on the write path; zero lock on the read path).
- In `components/extent-node/src/extent/write.rs` and `components/extent-node/src/extent/read_and_seal.rs`:
  - Acquire `self.writer_lock.lock()` in `append_entry`, `append_entries_batch_prevalidated`, `replicate_entry`, `replicate_batch`, `replicate_raw_batch`, `finalize_crc32`, and `try_verify_checksum` — making `Extent`'s entire `pub` `&self` API 100% sound and eliminating all 8 `UnsafeCell` `unsafe` blocks.
  - Use `self.writer_lock.get_mut()` in `Extent::reset(&mut self)` (zero locking cost).
  - Replace all `arena_as_bytes()` callers (`read_records`, `read_wire_slice`, `committed_slice`, `committed_data`) with `ArenaBuffer::committed_owned_slice` strictly bounded by `committed_bytes` (zero extra copies, zero uninitialized slice UB).

### 3. Eliminate `unsafe` in `SparseExtentIndex`
- In `components/extent-node/src/extent/index.rs`:
  - Replace `zeroed_atomic_u64_pair_slice` (`Box::into_raw` / `Box::from_raw` tuple cast) with safe `(0..slots).map(|_| (AtomicU64::new(0), AtomicU64::new(0))).collect::<Vec<_>>().into_boxed_slice()`.

### 4. Eliminate All 5 `unsafe { std::env::set_var(...) }` Calls in Tests
- In `components/common/src/config.rs` and `components/extent-node/src/s3.rs`:
  - Add optional `pub s3_endpoint: String` and `pub s3_region: String` (both default `""`, falling back to `AWS_ENDPOINT_URL_S3` / `AWS_ENDPOINT_URL` / `AWS_REGION` env vars when empty).
- In `tests/s3_flush/shutdown_and_rolling_restart.rs`, `tests/s3_flush/helpers.rs`, `tests/timestamp_lookup/helpers.rs`, and `tests/node_isolation/helpers.rs`:
  - Pass explicit `s3_endpoint` / `s3_region` via `ExtentNodeConfig` instead of mutating process environment variables with `unsafe { std::env::set_var(...) }`.

### 5. Verification & Soundness Tests
- Add unit tests in `components/extent-node/src/extent/tests.rs` verifying:
  - Concurrent `append_entry` + `read_records` + `read_wire_slice` + `seal(None)` from multiple threads (exercising sound `Sync`, `writer_lock`, and bounded `OwnedArenaSlice`).
  - `can_recycle()` returns `false` while an `OwnedArenaSlice` / `Bytes` is live and `true` once dropped, and `reset()` enforces exclusive ownership.
- Verify with:
  - `cargo fmt --all -- --check`
  - `cargo clippy --workspace --all-targets -- -D warnings`
  - `cargo test --workspace --lib` (`CARGO_TARGET_DIR=/data/repo/lake-stream/target`)

---

## Estimated Performance Impact

- **Bounded `OwnedArenaSlice`:** **0 ns** (same `Arc::clone` + `Bytes::from_owner` directly on `[start..end)` with zero copies; retains lazy OS demand-paging via `alloc` so RSS remains `1.6 GiB` vs. `7.8 GiB` reserved at 1,000 partitions).
- **`parking_lot::Mutex<crc32fast::Hasher>`:**
  - Read path: **0 ns** (remains 100% lock-free).
  - Secondary replication path: **~10–15 ns faster** (replaces `std::sync::Mutex<()>` with `parking_lot::Mutex`).
  - Primary append path: **+5–8 ns per batch** (~0.0003% of `2.6 ms` `RF=3` Produce latency; ~0.15% of 1 core at 250k batches/s).
- **Safe `SparseExtentIndex` allocation:** **0 ns on hot path** (identical `Box<[(AtomicU64, AtomicU64)]>` memory layout; ~2 µs for 8 MiB / ~60–100 µs for 256 MiB on cold extent allocation only; recycled extents still `reset()` in ~1 ns).
- **Explicit `s3_endpoint` / `s3_region` config:** **0 ns** (read once at `ExtentNode` startup).
