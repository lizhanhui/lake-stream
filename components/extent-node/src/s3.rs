//! Unified object storage client for flushed extent persistence and cold reads.
//!
//! Backed by Apache Arrow's [`object_store`] crate (`Arc<dyn ObjectStore>`), supporting:
//! - `s3://<bucket>` (AWS S3, Tencent Cloud COS, MinIO, S3-compatible stores)
//! - `gs://<bucket>` (Google Cloud Storage)
//! - `az://<container>` / `abfs://<container>` (Azure Blob Storage)
//! - `file://<directory>` (local filesystem)
//! - `memory://` (in-memory store for hermetic tests)
//!
//! Supports automatic concurrent multipart uploads above `multipart_threshold` with
//! cancel-safe abort cleanup on drop, byte-range and RFC 9110 suffix-range reads with
//! transparent Azure `NotSupported` and HTTP 416 `InvalidRange` fallbacks (`T-14`),
//! and per-request connect/read/attempt timeouts (`CARBON-008`).

use std::error::Error;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use common::config::ExtentNodeConfig;
use futures_util::stream::{self, StreamExt};
use log::{info, warn};
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::client::SpawnedReqwestConnector;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    ClientOptions, GetOptions, GetRange, MultipartUpload, ObjectStore, ObjectStoreExt, RetryConfig,
};
use snafu::IntoError;
use tokio::runtime::{Handle, Runtime};
use url::{Host, Url};

use crate::s3_codec::Compression;

/// Maximum retries for transient object-store HTTP requests (5xx, 429, connect/timeout).
const DEFAULT_MAX_RETRIES: usize = 3;

/// Dedicated background Tokio runtime isolating S3 HTTP/TLS handshakes, DNS,
/// and SigV4 payload SHA-256 hashing from ExtentNode's hot append/replication
/// worker threads.
fn s3_io_handle() -> Handle {
    static S3_IO_RUNTIME: OnceLock<Runtime> = OnceLock::new();
    S3_IO_RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("s3-io")
                .enable_all()
                .build()
                .expect("failed to build dedicated s3-io tokio runtime")
        })
        .handle()
        .clone()
}

/// Object store client wrapper for flushed extent storage.
///
/// Initialized from `ExtentNodeConfig::object_store_url` (or legacy `s3_bucket`).
/// Uses `Arc<dyn ObjectStore>` internally so AWS S3, Tencent COS, MinIO, GCS,
/// Azure Blob, local filesystem, and in-memory stores share a single code path.
pub struct S3Client {
    store: Arc<dyn ObjectStore>,
    bucket: String,
    namespace: String,
    compression: Compression,
    multipart_threshold: usize,
    part_size: usize,
    concurrency: usize,
    attempt_timeout: Duration,
    /// When true (remote network stores), offload `put_object` / multipart uploads
    /// onto `s3_io_handle()` so SigV4 payload hashing and TLS/HTTP framing never
    /// preempt ExtentNode's hot append/replication Tokio workers.
    offload_io: bool,
}

impl S3Client {
    /// Create a new [`S3Client`] from the given [`ExtentNodeConfig`].
    ///
    /// Returns `None` if both `object_store_url` and `s3_bucket` are empty
    /// (object storage flush disabled). Panics if an explicitly configured
    /// storage URL fails to initialize so misconfigurations fail fast.
    pub async fn new(config: &ExtentNodeConfig) -> Option<Self> {
        Self::try_new(config).unwrap_or_else(|e| {
            panic!("failed to initialize object store from ExtentNodeConfig: {e:?}")
        })
    }

    /// Fallible constructor from [`ExtentNodeConfig`].
    pub fn try_new(config: &ExtentNodeConfig) -> Result<Option<Self>, S3Error> {
        let raw_url = if !config.object_store_url.is_empty() {
            config.object_store_url.clone()
        } else if !config.s3_bucket.is_empty() {
            format!("s3://{}", config.s3_bucket)
        } else {
            return Ok(None);
        };

        let (store, bucket, offload_io) = build_object_store(&raw_url, config)?;
        let compression = Compression::from_config(&config.s3_compression).unwrap_or_else(|e| {
            warn!("invalid s3_compression config: {e}, defaulting to None");
            Compression::None
        });
        let connect_timeout = Duration::from_secs(config.s3_connect_timeout_secs.max(1));
        let read_timeout = Duration::from_secs(config.s3_read_timeout_secs.max(1));
        let attempt_timeout = Duration::from_secs(config.s3_operation_attempt_timeout_secs.max(1));

        info!(
            "ObjectStore client initialized: url={}, bucket={}, namespace={}, path_style={}, \
             compression={:?}, multipart_threshold={}, part_size={}, concurrency={}, \
             timeouts=(connect={:?}, read={:?}, attempt={:?})",
            raw_url,
            bucket,
            config.s3_namespace,
            config.s3_path_style,
            compression,
            config.s3_multipart_threshold,
            config.s3_multipart_part_size,
            config.s3_multipart_concurrency,
            connect_timeout,
            read_timeout,
            attempt_timeout,
        );

        Ok(Some(Self {
            store,
            bucket,
            namespace: config.s3_namespace.clone(),
            compression,
            multipart_threshold: config.s3_multipart_threshold,
            part_size: config.s3_multipart_part_size,
            concurrency: config.s3_multipart_concurrency,
            attempt_timeout,
            offload_io,
        }))
    }

    /// Construct an [`S3Client`] around an explicit [`ObjectStore`] implementation
    /// (e.g., `Arc::new(InMemory::new())` for hermetic unit/integration tests).
    pub fn from_store(
        store: Arc<dyn ObjectStore>,
        bucket: impl Into<String>,
        config: &ExtentNodeConfig,
    ) -> Self {
        let compression = Compression::from_config(&config.s3_compression).unwrap_or_else(|e| {
            warn!("invalid s3_compression config: {e}, defaulting to None");
            Compression::None
        });
        let attempt_timeout = Duration::from_secs(config.s3_operation_attempt_timeout_secs.max(1));
        Self {
            store,
            bucket: bucket.into(),
            namespace: config.s3_namespace.clone(),
            compression,
            multipart_threshold: config.s3_multipart_threshold,
            part_size: config.s3_multipart_part_size,
            concurrency: config.s3_multipart_concurrency,
            attempt_timeout,
            offload_io: false,
        }
    }

    /// Underlying [`ObjectStore`] handle.
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// Configured per-attempt operation timeout (`CARBON-008`).
    pub fn attempt_timeout(&self) -> Duration {
        self.attempt_timeout
    }

    /// Upload data to object storage at the given key.
    ///
    /// Automatically selects single `put` or concurrent multipart upload based on
    /// data size vs `multipart_threshold`.
    pub async fn upload(&self, key: &str, data: impl Into<Bytes>) -> Result<(), S3Error> {
        let data: Bytes = data.into();
        if data.len() < self.multipart_threshold {
            return self.put_object(key, data).await;
        }
        let store = Arc::clone(&self.store);
        let key = key.to_string();
        let part_size = self.part_size.max(1);
        let concurrency = self.concurrency.max(1);
        if self.offload_io {
            s3_io_handle()
                .spawn(multipart_upload(
                    store,
                    key.clone(),
                    data,
                    part_size,
                    concurrency,
                ))
                .await
                .map_err(|e| {
                    PutFailedSnafu { key }.into_error(object_store::Error::Generic {
                        store: "s3-io",
                        source: Box::new(e),
                    })
                })?
        } else {
            multipart_upload(store, key, data, part_size, concurrency).await
        }
    }

    /// Single-request upload via `put`.
    pub async fn put_object(&self, key: &str, data: impl Into<Bytes>) -> Result<(), S3Error> {
        let path = ObjectPath::from(key);
        let data: Bytes = data.into();
        if self.offload_io {
            let store = Arc::clone(&self.store);
            let key_owned = key.to_string();
            s3_io_handle()
                .spawn(async move {
                    store
                        .put(&path, data.into())
                        .await
                        .map_err(|e| PutFailedSnafu { key: key_owned }.into_error(e))
                })
                .await
                .map_err(|e| {
                    PutFailedSnafu {
                        key: key.to_string(),
                    }
                    .into_error(object_store::Error::Generic {
                        store: "s3-io",
                        source: Box::new(e),
                    })
                })??;
        } else {
            self.store.put(&path, data.into()).await.map_err(|e| {
                PutFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e)
            })?;
        }
        Ok(())
    }

    /// Download an object by key.
    pub async fn get_object(&self, key: &str) -> Result<Vec<u8>, S3Error> {
        let path = ObjectPath::from(key);
        let resp = self.store.get(&path).await.map_err(|e| {
            GetFailedSnafu {
                key: key.to_string(),
            }
            .into_error(e)
        })?;
        let data = resp.bytes().await.map_err(|e| {
            BodyReadFailedSnafu {
                key: key.to_string(),
            }
            .into_error(e)
        })?;
        Ok(data.into())
    }

    /// Download an inclusive byte range `[start, end_inclusive]` of an object.
    pub async fn get_object_range(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<Vec<u8>, S3Error> {
        let path = ObjectPath::from(key);
        let end_exclusive = end_inclusive.saturating_add(1);
        let data = self
            .store
            .get_range(&path, start..end_exclusive)
            .await
            .map_err(|e| {
                GetFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e)
            })?;
        Ok(data.into())
    }

    /// Download the last `suffix_bytes` of an object using an RFC 9110
    /// suffix byte-range request (`Range: bytes=-{suffix_bytes}`).
    ///
    /// Standard S3, Tencent COS, GCS, MinIO, LocalFileSystem, and InMemory return
    /// `min(file_size, suffix_bytes)` bytes in a single GET without a prior HEAD.
    ///
    /// Transparent fallbacks:
    /// - Backends without suffix-range support (e.g., Azure Blob returning
    ///   `Error::NotSupported`): issue `head()` + bounded `get_range()`.
    /// - Strict S3 proxies rejecting an oversized suffix with HTTP 416
    ///   `InvalidRange` (`T-14`): fall back to full `get_object(key)`.
    pub async fn get_object_suffix(
        &self,
        key: &str,
        suffix_bytes: usize,
    ) -> Result<Vec<u8>, S3Error> {
        let path = ObjectPath::from(key);
        let suffix_len = suffix_bytes.max(1) as u64;
        let opts = GetOptions {
            range: Some(GetRange::Suffix(suffix_len)),
            ..Default::default()
        };
        match self.store.get_opts(&path, opts).await {
            Ok(resp) => {
                let data = resp.bytes().await.map_err(|e| {
                    BodyReadFailedSnafu {
                        key: key.to_string(),
                    }
                    .into_error(e)
                })?;
                Ok(data.into())
            }
            Err(object_store::Error::NotSupported { .. }) => {
                // Azure Blob does not support RFC 9110 suffix ranges; resolve via HEAD + bounded range.
                let meta = self.store.head(&path).await.map_err(|e| {
                    GetFailedSnafu {
                        key: key.to_string(),
                    }
                    .into_error(e)
                })?;
                if meta.size == 0 {
                    return Ok(Vec::new());
                }
                let start = meta.size.saturating_sub(suffix_len);
                let data = self
                    .store
                    .get_range(&path, start..meta.size)
                    .await
                    .map_err(|e| {
                        GetFailedSnafu {
                            key: key.to_string(),
                        }
                        .into_error(e)
                    })?;
                Ok(data.into())
            }
            Err(e) if should_fallback_suffix_to_full_get(&e) => self.get_object(key).await,
            Err(e) => Err(GetFailedSnafu {
                key: key.to_string(),
            }
            .into_error(e)),
        }
    }

    /// Delete an object by key (idempotent: missing objects succeed, matching S3 semantics).
    pub async fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        let path = ObjectPath::from(key);
        match self.store.delete(&path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(DeleteFailedSnafu {
                key: key.to_string(),
            }
            .into_error(e)),
        }
    }

    /// Check if an object exists (HEAD request, no body download).
    pub async fn exists(&self, key: &str) -> bool {
        let path = ObjectPath::from(key);
        self.store.head(&path).await.is_ok()
    }

    /// The configured bucket / container / root label.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// The configured object key namespace prefix.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// The configured compression algorithm for flushed extent chunks.
    pub fn compression(&self) -> Compression {
        self.compression
    }
}

/// Detect HTTP 416 `Range Not Satisfiable` / S3 `InvalidRange` wrapped in `object_store::Error`.
/// Returns `true` when an S3-compatible store rejects or returns a non-206 full response for an
/// oversized suffix range (`Range: bytes=-N` where `N >= object_size`):
/// - MinIO / Silo return HTTP `416 Range Not Satisfiable` / `InvalidRange`.
/// - Tencent COS returns HTTP `200 OK` with the full object, which `object_store` rejects with
///   `GetResultError::NotPartial` (`"Received non-partial response when range requested"`).
fn should_fallback_suffix_to_full_get(err: &object_store::Error) -> bool {
    if !matches!(err, object_store::Error::Generic { .. }) {
        return false;
    }
    let msg = err.to_string();
    msg.contains("416")
        || msg.contains("Range Not Satisfiable")
        || msg.contains("InvalidRange")
        || msg.contains("non-partial response")
        || msg.contains("Content-Range header not present")
}

/// Normalize an S3-compatible endpoint URL for virtual-hosted-style requests.
///
/// `aws-sdk-s3` automatically prepends `{bucket}.` to `endpoint_url` when
/// `force_path_style = false` (e.g., `https://cos.ap-guangzhou.myqcloud.com` ->
/// `https://{bucket}.cos.ap-guangzhou.myqcloud.com`). `object_store`'s
/// `AmazonS3Builder::with_virtual_hosted_style_request(true)` expects the bucket
/// host to already be present in `endpoint`, so prepend it when using a domain host
/// that does not already start with `{bucket}.`.
fn normalize_virtual_hosted_endpoint(endpoint: &str, bucket: &str) -> String {
    let Ok(mut parsed) = Url::parse(endpoint) else {
        return endpoint.to_string();
    };
    let Some(Host::Domain(domain)) = parsed.host() else {
        return endpoint.to_string();
    };
    let expected_prefix = format!("{bucket}.");
    if domain
        .to_ascii_lowercase()
        .starts_with(&expected_prefix.to_ascii_lowercase())
    {
        return endpoint.to_string();
    }
    let new_host = format!("{bucket}.{domain}");
    if parsed.set_host(Some(&new_host)).is_ok() {
        // Strip trailing slash added by `Url::as_str()` when original had none.
        parsed.as_str().trim_end_matches('/').to_string()
    } else {
        endpoint.to_string()
    }
}

/// Build an [`ObjectStore`] from a storage URL (`s3://`, `gs://`, `az://`, `abfs://`,
/// `file://`, or `memory://`) and [`ExtentNodeConfig`].
fn build_object_store(
    raw_url: &str,
    config: &ExtentNodeConfig,
) -> Result<(Arc<dyn ObjectStore>, String, bool), S3Error> {
    let parsed = Url::parse(raw_url).map_err(|e| {
        InitFailedSnafu {
            url: raw_url.to_string(),
        }
        .into_error(Box::new(e) as Box<dyn Error + Send + Sync>)
    })?;

    let connect_timeout = Duration::from_secs(config.s3_connect_timeout_secs.max(1));
    let read_timeout = Duration::from_secs(config.s3_read_timeout_secs.max(1));
    let attempt_timeout = Duration::from_secs(config.s3_operation_attempt_timeout_secs.max(1));

    let client_options = ClientOptions::new()
        .with_connect_timeout(connect_timeout)
        .with_read_timeout(read_timeout)
        .with_timeout(attempt_timeout);

    let retry_config = RetryConfig {
        max_retries: DEFAULT_MAX_RETRIES,
        retry_timeout: attempt_timeout
            .saturating_mul(2)
            .max(Duration::from_secs(30)),
        ..RetryConfig::default()
    };

    match parsed.scheme() {
        "s3" | "s3a" => {
            let bucket = parsed
                .host_str()
                .filter(|h| !h.is_empty())
                .ok_or_else(|| {
                    InitFailedSnafu {
                        url: raw_url.to_string(),
                    }
                    .into_error("s3:// URL must include a bucket name".into())
                })?
                .to_string();

            let virtual_hosted = !config.s3_path_style;
            let mut builder = AmazonS3Builder::from_env()
                .with_bucket_name(&bucket)
                .with_virtual_hosted_style_request(virtual_hosted)
                .with_client_options(client_options)
                .with_http_connector(SpawnedReqwestConnector::new(s3_io_handle()))
                .with_retry(retry_config);

            if !config.s3_region.is_empty() {
                builder = builder.with_region(&config.s3_region);
            }

            // Prefer explicit `config.s3_endpoint`, falling back to standard S3 endpoint env vars:
            // 1) enable plain HTTP automatically for local `http://` endpoints (MinIO/Silo),
            // 2) prepend `{bucket}.` when virtual-hosted style is enabled (Tencent COS).
            let effective_endpoint = if !config.s3_endpoint.is_empty() {
                Some(config.s3_endpoint.clone())
            } else {
                std::env::var("AWS_ENDPOINT_URL_S3")
                    .ok()
                    .filter(|v| !v.is_empty())
                    .or_else(|| {
                        std::env::var("AWS_ENDPOINT_URL")
                            .ok()
                            .filter(|v| !v.is_empty())
                    })
                    .or_else(|| std::env::var("AWS_ENDPOINT").ok().filter(|v| !v.is_empty()))
            };

            if let Some(ep) = effective_endpoint {
                if ep.starts_with("http://") {
                    builder = builder.with_allow_http(true);
                }
                let effective_ep = if virtual_hosted {
                    normalize_virtual_hosted_endpoint(&ep, &bucket)
                } else {
                    ep
                };
                builder = builder.with_endpoint(effective_ep);
            }

            let store = builder.build().map_err(|e| {
                InitFailedSnafu {
                    url: raw_url.to_string(),
                }
                .into_error(Box::new(e) as Box<dyn Error + Send + Sync>)
            })?;
            Ok((Arc::new(store), bucket, true))
        }
        "gs" | "gcs" => {
            let bucket = parsed
                .host_str()
                .filter(|h| !h.is_empty())
                .ok_or_else(|| {
                    InitFailedSnafu {
                        url: raw_url.to_string(),
                    }
                    .into_error("gs:// URL must include a bucket name".into())
                })?
                .to_string();
            let store = GoogleCloudStorageBuilder::from_env()
                .with_bucket_name(&bucket)
                .with_client_options(client_options)
                .with_http_connector(SpawnedReqwestConnector::new(s3_io_handle()))
                .with_retry(retry_config)
                .build()
                .map_err(|e| {
                    InitFailedSnafu {
                        url: raw_url.to_string(),
                    }
                    .into_error(Box::new(e) as Box<dyn Error + Send + Sync>)
                })?;
            Ok((Arc::new(store), bucket, true))
        }
        "az" | "abfs" | "abfss" => {
            let container = parsed
                .host_str()
                .filter(|h| !h.is_empty())
                .ok_or_else(|| {
                    InitFailedSnafu {
                        url: raw_url.to_string(),
                    }
                    .into_error("az:// URL must include a container name".into())
                })?
                .to_string();
            let store = MicrosoftAzureBuilder::from_env()
                .with_container_name(&container)
                .with_client_options(client_options)
                .with_http_connector(SpawnedReqwestConnector::new(s3_io_handle()))
                .with_retry(retry_config)
                .build()
                .map_err(|e| {
                    InitFailedSnafu {
                        url: raw_url.to_string(),
                    }
                    .into_error(Box::new(e) as Box<dyn Error + Send + Sync>)
                })?;
            Ok((Arc::new(store), container, true))
        }
        "file" => {
            let dir = parsed.to_file_path().map_err(|_| {
                InitFailedSnafu {
                    url: raw_url.to_string(),
                }
                .into_error("invalid file:// directory path".into())
            })?;
            std::fs::create_dir_all(&dir).map_err(|e| {
                InitFailedSnafu {
                    url: raw_url.to_string(),
                }
                .into_error(Box::new(e) as Box<dyn Error + Send + Sync>)
            })?;
            let store = LocalFileSystem::new_with_prefix(&dir).map_err(|e| {
                InitFailedSnafu {
                    url: raw_url.to_string(),
                }
                .into_error(Box::new(e) as Box<dyn Error + Send + Sync>)
            })?;
            Ok((Arc::new(store), dir.to_string_lossy().into_owned(), false))
        }
        "memory" => Ok((Arc::new(InMemory::new()), "memory".to_string(), false)),
        scheme => Err(InitFailedSnafu {
            url: raw_url.to_string(),
        }
        .into_error(format!("unsupported object_store_url scheme '{scheme}'").into())),
    }
}

/// Multipart upload: split data into `part_size` zero-copy `Bytes` slices and upload
/// concurrently via [`MultipartUpload`].
///
/// Guards mid-flight cancellation (e.g., SIGTERM shutdown timeout) by holding the
/// [`MultipartUpload`] handle inside a `Drop` guard that spawns `abort()` if the
/// future is dropped before completion.
async fn multipart_upload(
    store: Arc<dyn ObjectStore>,
    key: String,
    data: Bytes,
    part_size: usize,
    concurrency: usize,
) -> Result<(), S3Error> {
    let path = ObjectPath::from(key.as_str());
    let data_len = data.len();

    let upload = store
        .put_multipart(&path)
        .await
        .map_err(|e| CreateMultipartFailedSnafu { key: key.clone() }.into_error(e))?;

    struct MultipartAbortGuard {
        upload: Option<Box<dyn MultipartUpload>>,
        key: String,
    }
    impl MultipartAbortGuard {
        async fn abort_now(&mut self) {
            if let Some(mut upload) = self.upload.take() {
                let _ = upload.abort().await;
            }
        }
    }
    impl Drop for MultipartAbortGuard {
        fn drop(&mut self) {
            if let Some(mut upload) = self.upload.take()
                && let Ok(handle) = Handle::try_current()
            {
                let key = std::mem::take(&mut self.key);
                handle.spawn(async move {
                    warn!("multipart upload cancelled for {key}, aborting upload");
                    let _ = upload.abort().await;
                });
            }
        }
    }

    let mut guard = MultipartAbortGuard {
        upload: Some(upload),
        key: key.clone(),
    };

    let num_parts = data_len.div_ceil(part_size);
    info!(
        "multipart upload: key={}, size={}, parts={}, part_size={}, concurrency={}",
        key, data_len, num_parts, part_size, concurrency,
    );

    // Build all part upload futures upfront (zero-copy `Bytes::slice`) so part
    // numbers are assigned sequentially while HTTP uploads execute concurrently
    // up to `concurrency` in flight.
    let part_futures: Vec<_> = {
        let upload = guard.upload.as_mut().expect("upload active");
        (0..num_parts)
            .map(|i| {
                let start = i * part_size;
                let end = std::cmp::min(start + part_size, data_len);
                let part_number = (i + 1) as i32;
                let fut = upload.put_part(data.slice(start..end).into());
                async move { (part_number, fut.await) }
            })
            .collect()
    };

    let results: Vec<(i32, object_store::Result<()>)> = stream::iter(part_futures)
        .buffer_unordered(concurrency)
        .collect()
        .await;

    for (part_number, res) in results {
        if let Err(e) = res {
            warn!(
                "multipart upload part {part_number} failed for {}, aborting: {e}",
                key
            );
            guard.abort_now().await;
            return Err(UploadPartFailedSnafu { key, part_number }.into_error(e));
        }
    }

    let complete_res = guard
        .upload
        .as_mut()
        .expect("upload active")
        .complete()
        .await;

    match complete_res {
        Ok(_) => {
            // Disarm drop guard — upload is atomically committed.
            guard.upload = None;
            Ok(())
        }
        Err(e) => {
            warn!(
                "complete_multipart_upload failed for {}, aborting: {e}",
                key
            );
            guard.abort_now().await;
            Err(CompleteMultipartFailedSnafu { key }.into_error(e))
        }
    }
}

/// Errors from object store operations.
#[derive(snafu::Snafu)]
#[snafu(visibility(pub))]
#[snafu_virtstack::stack_trace_debug]
pub enum S3Error {
    #[snafu(display("object_store init({url}) failed"))]
    InitFailed {
        url: String,
        #[snafu(source)]
        error: Box<dyn Error + Send + Sync>,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("put_object({key}) failed"))]
    PutFailed {
        key: String,
        #[snafu(source)]
        error: object_store::Error,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("get_object({key}) failed"))]
    GetFailed {
        key: String,
        #[snafu(source)]
        error: object_store::Error,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("delete_object({key}) failed"))]
    DeleteFailed {
        key: String,
        #[snafu(source)]
        error: object_store::Error,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("body read for {key} failed"))]
    BodyReadFailed {
        key: String,
        #[snafu(source)]
        error: object_store::Error,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("create_multipart_upload({key}) failed"))]
    CreateMultipartFailed {
        key: String,
        #[snafu(source)]
        error: object_store::Error,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("upload_part({key}, part {part_number}) failed"))]
    UploadPartFailed {
        key: String,
        part_number: i32,
        #[snafu(source)]
        error: object_store::Error,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("complete_multipart_upload({key}) failed"))]
    CompleteMultipartFailed {
        key: String,
        #[snafu(source)]
        error: object_store::Error,
        #[snafu(implicit)]
        location: snafu::Location,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use futures_util::stream::BoxStream;
    use object_store::{
        CopyOptions, GetResult, ListResult, ObjectMeta, PutMultipartOptions, PutOptions,
        PutPayload, PutResult,
    };
    use std::fmt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Build an `S3Client` aimed at a local mock HTTP endpoint using `object_store::aws::AmazonS3Builder`.
    fn mock_s3_client(endpoint_url: &str) -> S3Client {
        let retry_config = RetryConfig {
            max_retries: 0,
            ..RetryConfig::default()
        };
        let store = AmazonS3Builder::new()
            .with_region("us-east-1")
            .with_bucket_name("test-bucket")
            .with_endpoint(endpoint_url)
            .with_access_key_id("test")
            .with_secret_access_key("test")
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_retry(retry_config)
            .build()
            .expect("build mock AmazonS3");

        let cfg = ExtentNodeConfig {
            s3_namespace: "ns".to_string(),
            ..Default::default()
        };
        S3Client::from_store(Arc::new(store), "test-bucket", &cfg)
    }

    /// T-14: Verify `S3Client::get_object_suffix` sends `Range: bytes=-{N}` on normal
    /// HTTP 206 responses and transparently falls back to full `get_object` when a
    /// strict proxy rejects an oversized suffix range with HTTP 416 InvalidRange.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_object_suffix_handles_206_and_416_fallback() {
        let body = b"0123456789abcdefghijklmnopqrstuvwxyz".to_vec();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        // 0 = normal 206, 1 = 416 InvalidRange (MinIO/Silo), 2 = 200 OK non-partial (Tencent COS)
        let oversized_mode = Arc::new(AtomicUsize::new(0));
        let request_count = Arc::new(AtomicUsize::new(0));
        let seen_ranges = Arc::new(parking_lot::Mutex::new(Vec::<Option<String>>::new()));

        let body_srv = body.clone();
        let mode_flag = Arc::clone(&oversized_mode);
        let req_cnt = Arc::clone(&request_count);
        let ranges_srv = Arc::clone(&seen_ranges);

        let server_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let body = body_srv.clone();
                let mode_flag = Arc::clone(&mode_flag);
                let req_cnt = Arc::clone(&req_cnt);
                let ranges_srv = Arc::clone(&ranges_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = match sock.read(&mut buf).await {
                        Ok(n) if n > 0 => n,
                        _ => return,
                    };
                    req_cnt.fetch_add(1, Ordering::Relaxed);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let range_hdr = req.lines().find_map(|line| {
                        let (k, v) = line.split_once(':')?;
                        k.eq_ignore_ascii_case("range")
                            .then(|| v.trim().to_string())
                    });
                    ranges_srv.lock().push(range_hdr.clone());

                    if let Some(ref r) = range_hdr
                        && let Some(suffix_str) = r.strip_prefix("bytes=-")
                        && let Ok(suffix_n) = suffix_str.parse::<usize>()
                    {
                        let mode = mode_flag.load(Ordering::Relaxed);
                        if mode == 1 && suffix_n > body.len() {
                            let err_xml = "<Error><Code>InvalidRange</Code></Error>";
                            let resp = format!(
                                "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                err_xml.len(),
                                err_xml
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                            return;
                        }
                        if mode == 2 && suffix_n > body.len() {
                            // Tencent COS behavior: returns HTTP 200 OK without Content-Range.
                            let header = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            let _ = sock.write_all(header.as_bytes()).await;
                            let _ = sock.write_all(&body).await;
                            return;
                        }
                        let start = body.len().saturating_sub(suffix_n);
                        let slice = &body[start..];
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nConnection: close\r\n\r\n",
                            slice.len(),
                            start,
                            body.len() - 1,
                            body.len()
                        );
                        let _ = sock.write_all(header.as_bytes()).await;
                        let _ = sock.write_all(slice).await;
                        return;
                    }

                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(header.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                });
            }
        });

        let client = mock_s3_client(&format!("http://{addr}"));

        // 1. Standard 206 suffix GET (last 10 bytes).
        let tail = client
            .get_object_suffix("ns/data/1/0_1.dat", 10)
            .await
            .unwrap();
        assert_eq!(tail, &body[body.len() - 10..]);
        assert_eq!(
            seen_ranges.lock().as_slice(),
            &[Some("bytes=-10".to_string())]
        );

        // 2. Oversized suffix rejected with HTTP 416 -> falls back cleanly to full GET.
        seen_ranges.lock().clear();
        oversized_mode.store(1, Ordering::Relaxed);
        let full = client
            .get_object_suffix("ns/data/1/0_1.dat", 65536)
            .await
            .unwrap();
        assert_eq!(full, body);
        assert_eq!(
            seen_ranges.lock().as_slice(),
            &[Some("bytes=-65536".to_string()), None]
        );

        // 3. Oversized suffix returning HTTP 200 OK (Tencent COS) -> falls back cleanly to full GET.
        seen_ranges.lock().clear();
        oversized_mode.store(2, Ordering::Relaxed);
        let full_cos = client
            .get_object_suffix("ns/data/1/0_1.dat", 65536)
            .await
            .unwrap();
        assert_eq!(full_cos, body);
        assert_eq!(
            seen_ranges.lock().as_slice(),
            &[Some("bytes=-65536".to_string()), None]
        );

        server_task.abort();
    }

    #[test]
    fn normalize_virtual_hosted_endpoint_rewrites_cos_domains_only() {
        assert_eq!(
            normalize_virtual_hosted_endpoint(
                "https://cos.ap-guangzhou.myqcloud.com",
                "stream-storage-1366919849"
            ),
            "https://stream-storage-1366919849.cos.ap-guangzhou.myqcloud.com"
        );
        // Already contains bucket prefix -> unchanged.
        assert_eq!(
            normalize_virtual_hosted_endpoint(
                "https://stream-storage-1366919849.cos.ap-guangzhou.myqcloud.com",
                "stream-storage-1366919849"
            ),
            "https://stream-storage-1366919849.cos.ap-guangzhou.myqcloud.com"
        );
        // IP literal endpoint -> unchanged.
        assert_eq!(
            normalize_virtual_hosted_endpoint("http://127.0.0.1:9000", "lake-stream-test"),
            "http://127.0.0.1:9000"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn in_memory_and_local_fs_crud_multipart_range_and_idempotent_delete() {
        // 1. InMemory via `memory://` URL with small multipart threshold to exercise multipart path.
        let mem_cfg = ExtentNodeConfig {
            object_store_url: "memory://".to_string(),
            s3_namespace: "ns".to_string(),
            s3_multipart_threshold: 16,
            s3_multipart_part_size: 8,
            s3_multipart_concurrency: 4,
            ..Default::default()
        };
        let mem_client = S3Client::new(&mem_cfg).await.expect("memory store init");
        exercise_round_trip(&mem_client).await;

        // 2. LocalFileSystem via `file://` URL.
        let tmp_dir = std::env::temp_dir().join(format!(
            "lake-stream-object-store-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        let fs_cfg = ExtentNodeConfig {
            object_store_url: format!("file://{}", tmp_dir.display()),
            s3_namespace: "ns".to_string(),
            s3_multipart_threshold: 16,
            s3_multipart_part_size: 8,
            s3_multipart_concurrency: 2,
            ..Default::default()
        };
        let fs_client = S3Client::new(&fs_cfg).await.expect("file store init");
        exercise_round_trip(&fs_client).await;
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    async fn exercise_round_trip(client: &S3Client) {
        let small_key = "ns/data/1/0_1.dat";
        let small_body = b"hello-world".to_vec();
        assert!(!client.exists(small_key).await);
        client.upload(small_key, small_body.clone()).await.unwrap();
        assert!(client.exists(small_key).await);
        assert_eq!(client.get_object(small_key).await.unwrap(), small_body);
        assert_eq!(
            client.get_object_range(small_key, 0, 4).await.unwrap(),
            b"hello"
        );
        assert_eq!(
            client.get_object_suffix(small_key, 5).await.unwrap(),
            b"world"
        );
        assert_eq!(
            client.get_object_suffix(small_key, 1024).await.unwrap(),
            small_body
        );

        // Multipart path (> 16 bytes, split into 8-byte parts).
        let large_key = "ns/data/1/1_10.dat";
        let large_body: Vec<u8> = (0..100u8).collect();
        client.upload(large_key, large_body.clone()).await.unwrap();
        assert_eq!(client.get_object(large_key).await.unwrap(), large_body);
        assert_eq!(
            client.get_object_range(large_key, 10, 19).await.unwrap(),
            &large_body[10..=19]
        );
        assert_eq!(
            client.get_object_suffix(large_key, 12).await.unwrap(),
            &large_body[88..]
        );

        // Idempotent delete (second delete on missing object must also succeed).
        client.delete_object(small_key).await.unwrap();
        assert!(!client.exists(small_key).await);
        client.delete_object(small_key).await.unwrap();
        client.delete_object(large_key).await.unwrap();
    }

    /// Wrapper simulating Azure Blob Storage, which rejects `GetRange::Suffix` with `NotSupported`.
    #[derive(Debug)]
    struct NoSuffixStore(Arc<InMemory>);

    impl fmt::Display for NoSuffixStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "NoSuffixStore")
        }
    }

    #[async_trait]
    impl ObjectStore for NoSuffixStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.0.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.0.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if matches!(options.range, Some(GetRange::Suffix(_))) {
                return Err(object_store::Error::NotSupported {
                    source: "suffix range not supported".into(),
                });
            }
            self.0.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.0.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.0.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.0.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_object_suffix_falls_back_on_not_supported_for_azure() {
        let store = Arc::new(NoSuffixStore(Arc::new(InMemory::new())));
        let client = S3Client::from_store(store, "az-container", &ExtentNodeConfig::default());
        let body = b"abcdefghijklmnopqrstuvwxyz".to_vec();
        client
            .put_object("ns/data/1/0_1.dat", body.clone())
            .await
            .unwrap();

        let tail = client
            .get_object_suffix("ns/data/1/0_1.dat", 6)
            .await
            .unwrap();
        assert_eq!(tail, b"uvwxyz");

        let all = client
            .get_object_suffix("ns/data/1/0_1.dat", 1024)
            .await
            .unwrap();
        assert_eq!(all, body);
    }
}
