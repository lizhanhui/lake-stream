# Migrate Object Storage to `object_store`

## Goal

Replace `aws-sdk-s3` and `aws-config` with Apache Arrow's [`object_store`](https://crates.io/crates/object_store) (`0.14.x`) behind `extent-node`'s storage wrapper, enabling AWS S3/COS/MinIO, Google Cloud Storage (GCS), Azure Blob Storage, LocalFileSystem, and InMemory backends while dropping 20+ AWS SDK crates and preserving existing timeout (`CARBON-008`), suffix-range (`T-14`), multipart abort, and Helm/CI compatibility.

## Architecture Overview

```mermaid
flowchart TB
    subgraph extentNode [components/extent-node]
        Flusher["s3_flusher.rs (S3Uploader)"]
        Reader["s3_reader.rs (RangeFetcher)"]
        Seal["store/seal.rs (DeleteStream)"]
        Wrapper["s3.rs (S3Client wrapping Arc dyn ObjectStore)"]
    end

    subgraph backends [object_store 0.14.x Backends]
        S3["AmazonS3 (s3://, COS, MinIO, S3)"]
        GCS["GoogleCloudStorage (gs://)"]
        Azure["MicrosoftAzure (az://, abfs://)"]
        Local["LocalFileSystem (file://)"]
        Mem["InMemory (memory://)"]
    end

    Flusher --> Wrapper
    Reader --> Wrapper
    Seal --> Wrapper
    Wrapper --> S3
    Wrapper --> GCS
    Wrapper --> Azure
    Wrapper --> Local
    Wrapper --> Mem
```

## Phase 1: Workspace Dependencies

- Update [Cargo.toml](../../Cargo.toml) and [components/extent-node/Cargo.toml](../../components/extent-node/Cargo.toml):
  - Remove `aws-config` and `aws-sdk-s3` from `[workspace.dependencies]`, root `[dev-dependencies]`, and `extent-node`'s `[dependencies]`.
  - Add `object_store = { version = "0.14", features = ["aws", "gcp", "azure", "fs"] }` and `url = "2"` to `[workspace.dependencies]` and `components/extent-node/Cargo.toml` (and root `[dev-dependencies]` for `examples/s3-example.rs` and tests).
  - Verify `Cargo.lock` drops all `aws-sdk-*` and `aws-smithy-*` crates.

## Phase 2: Multi-Cloud Configuration & Helm Updates

- Update `ExtentNodeConfig` in [components/common/src/config.rs](../../components/common/src/config.rs):
  - Add `pub object_store_url: String` (default empty) accepting `s3://<bucket>`, `gs://<bucket>`, `az://<container>` / `abfs://<container>`, `file://<dir>`, or `memory://`.
  - Retain `s3_bucket`, `s3_path_style`, `s3_namespace`, `s3_compression`, `s3_multipart_*`, `s3_flush_concurrency`, and `s3_*_timeout_secs` for full backwards compatibility: when `object_store_url` is empty and `s3_bucket` is non-empty, resolve as `s3://{s3_bucket}`.
  - Remove `s3_profile` (credentials now resolve natively via env vars, EKS IRSA / `AWS_WEB_IDENTITY_TOKEN_FILE`, ECS container creds, IMDS, GCS ADC, or Azure workload identity).
- Update [conf/extent-node.toml](../../conf/extent-node.toml), [deploy/helm/lake-stream/values.yaml](../../deploy/helm/lake-stream/values.yaml), and [deploy/helm/lake-stream/templates/configmap-en.yaml](../../deploy/helm/lake-stream/templates/configmap-en.yaml):
  - Remove `s3_profile` / `extentNode.s3.profile`.
  - Document and wire optional `object_store_url` / `extentNode.s3.objectStoreUrl` alongside existing `extentNode.s3.*` values.

## Phase 3: Rewrite `S3Client` on `object_store`

- Refactor [components/extent-node/src/s3.rs](../../components/extent-node/src/s3.rs) while preserving the public method surface (`new`, `upload`, `put_object`, `get_object`, `get_object_range`, `get_object_suffix`, `delete_object`, `exists`, `bucket`, `namespace`, `compression`, `attempt_timeout`) so [components/extent-node/src/s3_flusher.rs](../../components/extent-node/src/s3_flusher.rs), [components/extent-node/src/s3_reader.rs](../../components/extent-node/src/s3_reader.rs), [components/extent-node/src/store/seal.rs](../../components/extent-node/src/store/seal.rs), and [components/extent-node/src/store/read.rs](../../components/extent-node/src/store/read.rs) require zero call-site changes:
  - Store `store: Arc<dyn ObjectStore>` internally and add a `S3Client::from_store(...)` constructor for hermetic `InMemory` / custom store injection in tests.
  - **Unified builder (`build_object_store`)**:
    - Configure `ClientOptions` with `with_connect_timeout`, `with_read_timeout`, and `with_timeout` from `ExtentNodeConfig` (`CARBON-008`), plus `RetryConfig` (`max_retries = 3`).
    - **`s3://` (and legacy `s3_bucket`)**: Build via `AmazonS3Builder::from_env().with_bucket_name(bucket)`. Explicitly bridge `AWS_ENDPOINT_URL` (since `object_store` reads `AWS_ENDPOINT` / `AWS_ENDPOINT_URL_S3` by default), set `with_allow_http(true)` when the endpoint uses `http://`, and normalize virtual-hosted-style endpoints when `!config.s3_path_style` by prepending `{bucket}.` to the endpoint host if not already present (preserving Tencent COS ergonomics).
    - **`gs://`**: Build via `GoogleCloudStorageBuilder::from_env().with_bucket_name(bucket)`.
    - **`az://` / `abfs://`**: Build via `MicrosoftAzureBuilder::from_env().with_container_name(container)`.
    - **`file://`**: Create root directory if missing and build `LocalFileSystem::new_with_prefix(path)`.
    - **`memory://`**: Build `InMemory::new()`.
  - **Operation parity & edge cases**:
    - `upload`: For `data.len() < multipart_threshold`, call `store.put(&path, data.into())`. Above threshold, initiate `store.put_multipart(&path)`, feed `part_size` slices through `WriteMultipart::new_with_chunk_size` with `wait_for_capacity(concurrency)`, call `finish()`, and guard mid-flight cancellation (e.g., SIGTERM grace timeout) so dropped futures spawn a best-effort abort.
    - `get_object_range(start, end_inclusive)`: Call `store.get_range(&path, start..(end_inclusive + 1))`.
    - `get_object_suffix(suffix_bytes)`: Issue `store.get_opts(&path, GetOptions { range: Some(GetRange::Suffix(n)), .. })`. On `object_store::Error::NotSupported` (Azure Blob), fall back to `head(&path)` + bounded `get_range`. On HTTP 416 / invalid-range error, fall back transparently to `get_object` (preserving `T-14`).
    - `delete_object`: Treat `object_store::Error::NotFound` as `Ok(())` so `LocalFileSystem` and `InMemory` match S3's idempotent delete semantics.
    - `exists`: `store.head(&path).await.is_ok()`.
  - Update `S3Error` variants to wrap `object_store::Error` (removing `ByteStreamError`).
  - Expand unit tests in [components/extent-node/src/s3.rs](../../components/extent-node/src/s3.rs):
    - Keep `get_object_suffix_handles_206_and_416_fallback` (`T-14`) against the mock HTTP server.
    - Add tests for virtual-hosted COS endpoint rewriting, `InMemory` & `LocalFileSystem` CRUD/range/suffix/multipart/idempotent-delete, and Azure `NotSupported` suffix fallback.

## Phase 4: Update Tests, Examples, & Docs

- Remove `s3_profile` / `AWS_PROFILE` plumbing from integration test helpers:
  - [tests/s3_flush/helpers.rs](../../tests/s3_flush/helpers.rs)
  - [tests/s3_flush/cold_reads_and_eviction.rs](../../tests/s3_flush/cold_reads_and_eviction.rs)
  - [tests/timestamp_lookup/helpers.rs](../../tests/timestamp_lookup/helpers.rs)
  - [tests/timestamp_lookup/s3_cold_and_retention_trim.rs](../../tests/timestamp_lookup/s3_cold_and_retention_trim.rs)
  - [tests/node_isolation/helpers.rs](../../tests/node_isolation/helpers.rs)
- Rewrite [examples/s3-example.rs](../../examples/s3-example.rs) to demonstrate `object_store` / `S3Client` across `s3://`, `gs://`, `az://`, `file://`, and `memory://` using environment variables.
- Update [docs/design.md](../../docs/design.md) references from `aws-sdk-s3` / `s3_profile` to `object_store` / `object_store_url`.

## Phase 5: Verification

- Run `cargo fmt --all -- --check` and `cargo clippy --locked --workspace --all-targets -- -D warnings`.
- Run `cargo test --locked -p extent-node` (verifying `T-14` HTTP 206/416 suffix fallback, multipart upload, virtual-hosted endpoint rewriting, `InMemory`, and `LocalFileSystem` tests).
- Run existing S3 integration targets (`tests/s3_flush`, `tests/timestamp_lookup`, `tests/node_isolation`, `tests/kafka`) against local S3/Silo (matching [.github/workflows/rust.yml](../../.github/workflows/rust.yml)) to verify zero regressions.

## Implementation Checklist

- [x] Replace `aws-sdk-s3` and `aws-config` with `object_store` 0.14 (`aws`, `gcp`, `azure`, `fs`) and `url` in workspace and `extent-node` `Cargo.toml`.
- [x] Add `object_store_url` and remove `s3_profile` in `ExtentNodeConfig`, `conf/extent-node.toml`, and Helm chart templates/values.
- [x] Rewrite `components/extent-node/src/s3.rs` on `Arc<dyn ObjectStore>` supporting S3/COS/MinIO, GCS, Azure Blob, `LocalFileSystem`, and `InMemory` with `CARBON-008` timeouts, multipart abort guard, `T-14` 416/Azure suffix fallback, and unit tests.
- [x] Update integration test helpers, `examples/s3-example.rs`, and `docs/design.md` to drop `s3_profile` / `aws-sdk-s3` references.
- [x] Verify `cargo fmt`, `clippy`, `extent-node` unit tests, and S3 integration suites pass cleanly.
