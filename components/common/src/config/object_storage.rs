use serde::{Deserialize, Serialize};

/// Default maximum number of concurrent S3 extent flushes per ExtentNode.
pub const DEFAULT_S3_FLUSH_CONCURRENCY: usize = 4;

/// Default TCP/TLS connect timeout (seconds) for S3 HTTP requests (`CARBON-008`).
pub const DEFAULT_S3_CONNECT_TIMEOUT_SECS: u64 = 5;

/// Default socket read timeout (seconds) for S3 HTTP responses (`CARBON-008`).
pub const DEFAULT_S3_READ_TIMEOUT_SECS: u64 = 30;

/// Default per-attempt operation timeout (seconds) for S3 requests (`CARBON-008`).
pub const DEFAULT_S3_OPERATION_ATTEMPT_TIMEOUT_SECS: u64 = 60;

/// Reusable object-storage configuration (AWS S3, Tencent COS, MinIO, GCS, Azure Blob,
/// local `file://`, or hermetic `memory://`) used for flushed extent persistence and
/// cold reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObjectStorageConfig {
    /// Unified object store URL for flushed extent storage.
    ///
    /// Supported schemes:
    /// - `s3://<bucket>` (AWS S3, Tencent COS, MinIO, S3-compatible)
    /// - `gs://<bucket>` (Google Cloud Storage)
    /// - `az://<container>` or `abfs://<container>` (Azure Blob Storage)
    /// - `file://<directory>` (local filesystem)
    /// - `memory://` (in-memory store for hermetic tests)
    ///
    /// When empty, falls back to `s3://{s3_bucket}` if `s3_bucket` is non-empty
    /// (empty `object_store_url` and empty `s3_bucket` disables object-store flush).
    pub object_store_url: String,

    /// Legacy S3 bucket name for flushed extent storage (shorthand for
    /// `object_store_url = "s3://{s3_bucket}"`). Defaults to empty.
    pub s3_bucket: String,

    /// Optional explicit S3 endpoint URL (overrides `AWS_ENDPOINT_URL_S3` /
    /// `AWS_ENDPOINT_URL` / `AWS_ENDPOINT` env vars when non-empty).
    pub s3_endpoint: String,

    /// Optional explicit S3 region (overrides `AWS_REGION` / `AWS_DEFAULT_REGION`
    /// env vars when non-empty).
    pub s3_region: String,

    /// Use path-style S3 addressing (s3.amazonaws.com/bucket/key instead of
    /// bucket.s3.amazonaws.com/key). Set to true for AWS S3; false for COS and
    /// most other S3-compatible services that require virtual-hosted style.
    /// Defaults to false.
    pub s3_path_style: bool,

    /// Object key namespace prefix. All extent objects for this node are stored under
    /// `{s3_namespace}/data/{stream_id}/...`. Allows multiple deployments to
    /// share a bucket. Defaults to `"default"`.
    pub s3_namespace: String,

    /// Compression algorithm for flushed extent files. Applied per-chunk (64 records)
    /// for random-access reads. Valid values: `"none"`, `"zstd"`, `"lz4"`.
    /// Defaults to `"none"`.
    pub s3_compression: String,

    /// Multipart upload threshold in bytes. Objects larger than this use multipart
    /// upload for parallel part uploads. Defaults to 64 MiB.
    pub s3_multipart_threshold: usize,

    /// Part size in bytes for multipart uploads. AWS minimum is 5 MiB.
    /// Defaults to 8 MiB.
    pub s3_multipart_part_size: usize,

    /// Maximum number of concurrent part uploads during multipart upload.
    /// Defaults to 8.
    pub s3_multipart_concurrency: usize,

    /// Maximum number of concurrent sealed extent flushes to object storage.
    /// Defaults to 4 so multiple active streams encode and upload concurrently.
    pub s3_flush_concurrency: usize,

    /// Connect timeout (seconds) for object-storage HTTP requests. Defaults to 5s (`CARBON-008`).
    pub s3_connect_timeout_secs: u64,

    /// Socket read timeout (seconds) for object-storage HTTP responses. Defaults to 30s (`CARBON-008`).
    pub s3_read_timeout_secs: u64,

    /// Per-attempt timeout (seconds) for object-storage operations (`PUT`/`HEAD`/`GET`).
    /// Defaults to 60s (`CARBON-008`).
    pub s3_operation_attempt_timeout_secs: u64,
}

impl Default for ObjectStorageConfig {
    fn default() -> Self {
        Self {
            object_store_url: String::new(),
            s3_bucket: String::new(),
            s3_endpoint: String::new(),
            s3_region: String::new(),
            s3_path_style: false,
            s3_namespace: "default".to_string(),
            s3_compression: "none".to_string(),
            s3_multipart_threshold: 64 * 1024 * 1024,
            s3_multipart_part_size: 8 * 1024 * 1024,
            s3_multipart_concurrency: 8,
            s3_flush_concurrency: DEFAULT_S3_FLUSH_CONCURRENCY,
            s3_connect_timeout_secs: DEFAULT_S3_CONNECT_TIMEOUT_SECS,
            s3_read_timeout_secs: DEFAULT_S3_READ_TIMEOUT_SECS,
            s3_operation_attempt_timeout_secs: DEFAULT_S3_OPERATION_ATTEMPT_TIMEOUT_SECS,
        }
    }
}

impl ObjectStorageConfig {
    /// Resolve the effective object-store URL, preferring `object_store_url` and
    /// falling back to `s3://{s3_bucket}` when `s3_bucket` is non-empty.
    pub fn effective_url(&self) -> Option<String> {
        if !self.object_store_url.is_empty() {
            Some(self.object_store_url.clone())
        } else if !self.s3_bucket.is_empty() {
            Some(format!("s3://{}", self.s3_bucket))
        } else {
            None
        }
    }
}
