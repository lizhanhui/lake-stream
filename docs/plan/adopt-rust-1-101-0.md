# Adopt Rust 1.101.0 Improvements

> **Reference:** [Announcing Rust 1.101.0](https://blog.rust-lang.org/2026/12/24/Rust-1.101.0/) · [Rust 1.101.0 Changelog](https://releases.rs/docs/1.101.0/)

Local dev and CI already run `rustc 1.101.0`, while `Cargo.toml` and `deploy/Dockerfile` remain pinned at `1.95`. Upgrading MSRV to `1.101` unlocks concrete build hygiene, I-cache / async hot-path, and stdlib improvements without introducing unnecessary churn.

## 1. Align MSRV, Docker Builder, and Reproducible Release Builds

- Bump `rust-version = "1.101"` in [`Cargo.toml`](../../Cargo.toml) and `ARG RUST_IMAGE=rust:1.101-trixie` in [`deploy/Dockerfile`](../../deploy/Dockerfile) so local builds, CI, and multi-arch GHCR images all use Rust 1.101.0 (LLVM 23+, in-place `Vec::into_boxed_slice` guarantee, and default `git` CLI fetches for the pinned `slatedb` git dependency).
- Add `[profile.release]` with `trim-paths = "object"` in [`Cargo.toml`](../../Cargo.toml) to sanitize host filesystem paths from release binaries, debuginfo, and `snafu-virtstack` `Location` panic/error traces, improving build reproducibility and privacy.

## 2. Cold-Path `#[optimize(size)]` and Targeted Hot `async fn` Inlining

- Annotate explicitly cold and large text-formatting/CLI functions with `#[optimize(size)]` to reduce release binary footprint and L1i cache pressure around hot data paths:
  - Cold helpers already marked `#[cold]`: `recalibrate_wall_clock` in [`components/extent-node/src/stream/metadata_and_producer.rs`](../../components/extent-node/src/stream/metadata_and_producer.rs) and `SlowEventTracker::{record_cold, format_text}` in [`components/common/src/stats.rs`](../../components/common/src/stats.rs).
  - Large cold Prometheus text renderers in [`components/extent-node/src/metrics/prometheus.rs`](../../components/extent-node/src/metrics/prometheus.rs), [`components/stream-manager/src/metrics.rs`](../../components/stream-manager/src/metrics.rs), and [`components/broker-core/src/metrics.rs`](../../components/broker-core/src/metrics.rs).
  - CLI table renderers in [`src/bin/lsctl/output.rs`](../../src/bin/lsctl/output.rs) and [`src/bin/lsctl/partition.rs`](../../src/bin/lsctl/partition.rs).
- Leverage Rust 1.101's compiler change (where `#[inline]` now applies to generated `Future::poll` state machines of `async fn`s) on thin hot-path async wrappers:
  - `PartitionStore::get` / `PartitionServer::dispatch` in [`components/partition-server/src/store.rs`](../../components/partition-server/src/store.rs) and [`components/partition-server/src/host.rs`](../../components/partition-server/src/host.rs).
  - `PartitionClient::get` / `PartitionClient::write_batch` in [`components/broker-kv/src/router.rs`](../../components/broker-kv/src/router.rs).
  - `ExtentNodeStore::handle_append` in [`components/extent-node/src/store/append.rs`](../../components/extent-node/src/store/append.rs).

## 3. Adopt High-Signal Stabilized Stdlib APIs

- Use `DebugStruct::field_with` for cleaner, unquoted `<redacted>` secret formatting in [`components/common/src/config/metadata.rs`](../../components/common/src/config/metadata.rs) (`MysqlConfig`), [`components/broker-core/src/config.rs`](../../components/broker-core/src/config.rs) (`BrokerConfig`), and [`components/broker-core/src/security/mod.rs`](../../components/broker-core/src/security/mod.rs) (`AuthCredentials`).
- Use `Vec::try_remove` where index-0 removal currently assumes non-emptiness (e.g., [`components/stream-manager/src/isolate.rs`](../../components/stream-manager/src/isolate.rs) and [`components/common/src/producer_state.rs`](../../components/common/src/producer_state.rs)) to eliminate avoidable panic paths.

## 4. Features Evaluated and Intentionally Skipped

- **`std::sync::SyncView`:** Requires `&mut Self` to access the wrapped `!Sync` field; our lock-free flat-combining cells (`StreamWriterCell` in [`components/extent-node/src/stream/pipeline.rs`](../../components/extent-node/src/stream/pipeline.rs) and `AckQueue` in [`components/extent-node/src/ack_queue.rs`](../../components/extent-node/src/ack_queue.rs)) access interior state through `&self` synchronized by `AtomicU64`, so `UnsafeCell` remains the right primitive.
- **`#[inline(always)]` + `#[target_feature]`:** SIMD CRC32C and SHA-NI/ARMv8 HMAC-SHA256/SHA-256 are already delegated to `crc-fast` and `aws-lc-rs` with no hand-rolled target-feature intrinsics in this repo.
- **`<[T]>::split_once`:** Takes a single-element predicate (`FnMut(&T) -> bool`), whereas HTTP header parsing in [`components/cloud-metadata/src/http.rs`](../../components/cloud-metadata/src/http.rs) splits on multi-byte delimiters (`\r\n\r\n`, `\r\n`), so `windows()` remains appropriate.
- **`build.profile` / `#[optimize(none)]`:** Best kept as developer-local `.cargo/config.toml` / ad-hoc debugging tools rather than committed workspace defaults.

## 5. Verification

- Run `cargo fmt --all -- --check` and `cargo clippy --locked --workspace --all-targets -- -D warnings`.
- Build release binaries (`cargo build --release --locked --bin extent-node --bin stream-manager --bin lake-broker --bin lsctl`) and verify with `strings` that workspace/home absolute paths are trimmed from release outputs.
- Run unit tests across `common`, `broker-core`, `extent-node`, `stream-manager`, `partition-server`, and `broker-kv`, plus a quick `distributed_kv` benchmark sanity check.

## Implementation Checklist

- [x] Bump MSRV to `1.101` in `Cargo.toml` and `deploy/Dockerfile` and enable `[profile.release] trim-paths = "object"`.
- [x] Add `#[optimize(size)]` to cold/rendering/CLI functions and `#[inline]` to thin hot `async fn` wrappers.
- [x] Adopt `DebugStruct::field_with` for secret redaction and `Vec::try_remove` where appropriate.
- [x] Verify `fmt`, `clippy`, release path trimming, and targeted unit tests.
