use std::error::Error;
use std::time::Duration;

use aws_config::timeout::TimeoutConfig;
use aws_sdk_s3::{self as s3, primitives::ByteStreamError};
use bytes::Bytes;
use common::config::ExtentNodeConfig;
use futures_util::stream::{self, StreamExt};
use log::{info, warn};
use snafu::IntoError;

use crate::s3_codec::Compression;

/// Maximum retries for each individual part upload.
const PART_MAX_RETRIES: u32 = 3;

/// S3 client wrapper for flushed extent storage.
///
/// Initialized from `ExtentNodeConfig::s3_profile` and `s3_bucket`.
/// Uses virtual-hosted-style addressing (required by COS and most S3-compatible services).
///
/// Supports automatic multipart upload for large objects: objects above
/// `multipart_threshold` are split into `part_size` chunks and uploaded
/// concurrently (up to `concurrency` parts in flight).
pub struct S3Client {
    client: s3::Client,
    bucket: String,
    namespace: String,
    compression: Compression,
    multipart_threshold: usize,
    part_size: usize,
    concurrency: usize,
    attempt_timeout: Duration,
}

impl S3Client {
    /// Create a new S3Client from the given ExtentNodeConfig.
    ///
    /// Returns `None` if `s3_bucket` is empty (S3 flush disabled).
    pub async fn new(config: &ExtentNodeConfig) -> Option<Self> {
        if config.s3_bucket.is_empty() {
            return None;
        }

        let mut loader = aws_config::from_env();
        if !config.s3_profile.is_empty() {
            loader = loader.profile_name(&config.s3_profile);
        }
        let aws_config = loader.load().await;

        let connect_timeout = Duration::from_secs(config.s3_connect_timeout_secs.max(1));
        let read_timeout = Duration::from_secs(config.s3_read_timeout_secs.max(1));
        let attempt_timeout = Duration::from_secs(config.s3_operation_attempt_timeout_secs.max(1));
        let timeout_config = TimeoutConfig::builder()
            .connect_timeout(connect_timeout)
            .read_timeout(read_timeout)
            .operation_attempt_timeout(attempt_timeout)
            .build();

        let mut builder = s3::config::Builder::from(&aws_config);
        builder.set_force_path_style(Some(config.s3_path_style));
        builder.set_timeout_config(Some(timeout_config));

        let client = s3::Client::from_conf(builder.build());

        let compression = Compression::from_config(&config.s3_compression).unwrap_or_else(|e| {
            log::warn!("invalid s3_compression config: {e}, defaulting to None");
            Compression::None
        });

        info!(
            "S3Client initialized: profile={}, bucket={}, namespace={}, path_style={}, compression={:?}, \
             multipart_threshold={}, part_size={}, concurrency={}, timeouts=(connect={:?}, read={:?}, attempt={:?})",
            config.s3_profile,
            config.s3_bucket,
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

        Some(Self {
            client,
            bucket: config.s3_bucket.clone(),
            namespace: config.s3_namespace.clone(),
            compression,
            multipart_threshold: config.s3_multipart_threshold,
            part_size: config.s3_multipart_part_size,
            concurrency: config.s3_multipart_concurrency,
            attempt_timeout,
        })
    }

    /// Configured per-attempt operation timeout (`CARBON-008`).
    pub fn attempt_timeout(&self) -> Duration {
        self.attempt_timeout
    }

    /// Upload data to S3 at the given key.
    ///
    /// Automatically selects single `put_object` or multipart upload based on
    /// data size vs `multipart_threshold`.
    pub async fn upload(&self, key: &str, data: impl Into<Bytes>) -> Result<(), S3Error> {
        let data: Bytes = data.into();
        if data.len() < self.multipart_threshold {
            return self.put_object(key, data).await;
        }
        // Spawn multipart as an independent future to avoid &self Send issues.
        let client = self.client.clone();
        let bucket = self.bucket.clone();
        let key = key.to_string();
        let part_size = self.part_size;
        let concurrency = self.concurrency;
        let handle = tokio::spawn(multipart_upload(
            client,
            bucket,
            key,
            data,
            part_size,
            concurrency,
        ));
        handle.await.unwrap()
    }

    /// Single-request upload via `put_object`.
    pub async fn put_object(&self, key: &str, data: impl Into<Bytes>) -> Result<(), S3Error> {
        let data: Bytes = data.into();
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(data.into())
            .send()
            .await
            .map_err(|e| {
                PutFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e.into())
            })?;

        Ok(())
    }

    /// Download an object from S3 by key.
    pub async fn get_object(&self, key: &str) -> Result<Vec<u8>, S3Error> {
        let resp = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| {
                GetFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e.into())
            })?;

        let data = resp
            .body
            .collect()
            .await
            .map_err(|e| {
                BodyReadFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e)
            })?
            .into_bytes();

        Ok(data.into())
    }

    /// Download an inclusive byte range `[start, end_inclusive]` of an object from S3.
    pub async fn get_object_range(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<Vec<u8>, S3Error> {
        let range = format!("bytes={start}-{end_inclusive}");
        let resp = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .range(range)
            .send()
            .await
            .map_err(|e| {
                GetFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e.into())
            })?;

        let data = resp
            .body
            .collect()
            .await
            .map_err(|e| {
                BodyReadFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e)
            })?
            .into_bytes();

        Ok(data.into())
    }

    /// Download the last `suffix_bytes` of an object from S3 using an RFC 9110
    /// suffix byte-range request (`Range: bytes=-{suffix_bytes}`).
    ///
    /// Standard S3, Tencent COS, and MinIO return `min(file_size, suffix_bytes)`
    /// bytes in a single GET request without requiring a prior HEAD call. If an
    /// S3-compatible proxy rejects an oversized suffix with HTTP 416 InvalidRange,
    /// transparently falls back to `get_object(key)`.
    pub async fn get_object_suffix(
        &self,
        key: &str,
        suffix_bytes: usize,
    ) -> Result<Vec<u8>, S3Error> {
        let range = format!("bytes=-{}", suffix_bytes.max(1));
        let resp = match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .range(range)
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(e) => {
                let is_invalid_range = e
                    .raw_response()
                    .is_some_and(|raw| raw.status().as_u16() == 416);
                if is_invalid_range {
                    return self.get_object(key).await;
                }
                return Err(GetFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e.into()));
            }
        };

        let data = resp
            .body
            .collect()
            .await
            .map_err(|e| {
                BodyReadFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e)
            })?
            .into_bytes();

        Ok(data.into())
    }

    /// Delete an object from S3 by key.
    pub async fn delete_object(&self, key: &str) -> Result<(), S3Error> {
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| {
                DeleteFailedSnafu {
                    key: key.to_string(),
                }
                .into_error(e.into())
            })?;

        Ok(())
    }

    /// Check if an object exists in S3 (HEAD request, no body download).
    pub async fn exists(&self, key: &str) -> bool {
        self.client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .is_ok()
    }

    /// The configured S3 bucket name.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// The configured S3 namespace prefix.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// The configured compression algorithm for S3 extent chunks.
    pub fn compression(&self) -> Compression {
        self.compression
    }
}

/// Multipart upload: split data into parts and upload concurrently.
///
/// Free function (not `&self`) so the returned future is `Send` —
/// all captured state is owned, satisfying `tokio::spawn` requirements.
///
/// 1. `create_multipart_upload` → `upload_id`
/// 2. Split data into `part_size` chunks (zero-copy via `Bytes::slice`)
/// 3. Upload parts concurrently (`buffer_unordered(concurrency)`)
/// 4. `complete_multipart_upload` with all ETags
/// 5. On error: `abort_multipart_upload` to clean up leaked parts
async fn multipart_upload(
    client: s3::Client,
    bucket: String,
    key: String,
    data: Bytes,
    part_size: usize,
    concurrency: usize,
) -> Result<(), S3Error> {
    let data_len = data.len();

    // 1. Initiate multipart upload.
    let create_resp = client
        .create_multipart_upload()
        .bucket(&bucket)
        .key(&key)
        .send()
        .await
        .map_err(|e| CreateMultipartFailedSnafu { key: key.clone() }.into_error(e.into()))?;

    let upload_id = create_resp
        .upload_id()
        .ok_or_else(|| {
            CreateMultipartFailedSnafu { key: key.clone() }
                .into_error("no upload_id in response".into())
        })?
        .to_string();

    // Best-effort cancellation cleanup: if this future is dropped/cancelled mid-flight
    // (e.g. during graceful shutdown timeout), spawn abort_multipart_upload.
    struct MultipartAbortGuard {
        client: s3::Client,
        bucket: String,
        key: String,
        upload_id: String,
        armed: bool,
    }
    impl Drop for MultipartAbortGuard {
        fn drop(&mut self) {
            if self.armed
                && let Ok(handle) = tokio::runtime::Handle::try_current()
            {
                let client = self.client.clone();
                let bucket = std::mem::take(&mut self.bucket);
                let key = std::mem::take(&mut self.key);
                let upload_id = std::mem::take(&mut self.upload_id);
                handle.spawn(async move {
                    warn!("multipart upload cancelled for {key}, aborting upload_id={upload_id}");
                    let _ = client
                        .abort_multipart_upload()
                        .bucket(&bucket)
                        .key(&key)
                        .upload_id(&upload_id)
                        .send()
                        .await;
                });
            }
        }
    }

    let mut abort_guard = MultipartAbortGuard {
        client: client.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        upload_id: upload_id.clone(),
        armed: true,
    };

    // 2. Build part descriptors (zero-copy slices of the Bytes buffer).
    let num_parts = data_len.div_ceil(part_size);
    let parts: Vec<(i32, Bytes)> = (0..num_parts)
        .map(|i| {
            let start = i * part_size;
            let end = std::cmp::min(start + part_size, data_len);
            let part_number = (i + 1) as i32; // S3 part numbers are 1-based
            (part_number, data.slice(start..end))
        })
        .collect();

    info!(
        "multipart upload: key={}, size={}, parts={}, part_size={}, concurrency={}",
        key, data_len, num_parts, part_size, concurrency,
    );

    // 3. Upload parts concurrently with per-part retry.
    // Note: collect into Result without `?` so part failures flow into the
    // `Err(e)` arm below and trigger `abort_multipart_upload`.
    let results: Vec<Result<s3::types::CompletedPart, S3Error>> =
        stream::iter(parts.into_iter().map(|(part_number, body)| {
            let client = client.clone();
            let bucket = bucket.clone();
            let key = key.clone();
            let upload_id = upload_id.clone();
            async move {
                upload_part_with_retry(&client, &bucket, &key, &upload_id, part_number, body).await
            }
        }))
        .buffer_unordered(concurrency)
        .collect()
        .await;

    let result: Result<Vec<s3::types::CompletedPart>, S3Error> = results
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map(|mut completed| {
            completed.sort_by_key(|p| p.part_number());
            completed
        });

    match result {
        Ok(completed_parts) => {
            // 4. Complete the multipart upload.
            let completed = s3::types::CompletedMultipartUpload::builder()
                .set_parts(Some(completed_parts))
                .build();

            if let Err(e) = client
                .complete_multipart_upload()
                .bucket(&bucket)
                .key(&key)
                .upload_id(&upload_id)
                .multipart_upload(completed)
                .send()
                .await
            {
                let err = CompleteMultipartFailedSnafu { key: key.clone() }.into_error(e.into());
                warn!(
                    "complete_multipart_upload failed for {}, aborting upload_id={}: {:?}",
                    key, upload_id, err
                );
                let _ = client
                    .abort_multipart_upload()
                    .bucket(&bucket)
                    .key(&key)
                    .upload_id(&upload_id)
                    .send()
                    .await;
                abort_guard.armed = false;
                return Err(err);
            }

            abort_guard.armed = false;
            Ok(())
        }
        Err(e) => {
            // 5. Abort on failure — clean up uploaded parts.
            warn!(
                "multipart upload failed for {}, aborting upload_id={}: {:?}",
                key, upload_id, e
            );
            let _ = client
                .abort_multipart_upload()
                .bucket(&bucket)
                .key(&key)
                .upload_id(&upload_id)
                .send()
                .await;
            abort_guard.armed = false;
            Err(e)
        }
    }
}

/// Upload a single part with exponential-backoff retry.
async fn upload_part_with_retry(
    client: &s3::Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: i32,
    body: Bytes,
) -> Result<s3::types::CompletedPart, S3Error> {
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        // Bytes::clone is O(1) — just an Arc increment.
        let result = client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(upload_id)
            .part_number(part_number)
            .body(body.clone().into())
            .send()
            .await;

        match result {
            Ok(resp) => {
                let e_tag = resp.e_tag().unwrap_or_default().to_string();
                return Ok(s3::types::CompletedPart::builder()
                    .part_number(part_number)
                    .e_tag(e_tag)
                    .build());
            }
            Err(e) => {
                if attempt >= PART_MAX_RETRIES {
                    return Err(UploadPartFailedSnafu {
                        key: key.to_string(),
                        part_number,
                    }
                    .into_error(e.into()));
                }
                let delay_ms = 100 * (1u64 << attempt); // 200ms, 400ms
                warn!(
                    "upload_part {}/{} attempt {}/{} failed: {}, retrying in {}ms",
                    key, part_number, attempt, PART_MAX_RETRIES, e, delay_ms,
                );
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
            }
        }
    }
}

/// Errors from S3 operations.
#[derive(snafu::Snafu)]
#[snafu(visibility(pub))]
#[snafu_virtstack::stack_trace_debug]
pub enum S3Error {
    #[snafu(display("put_object({key}) failed"))]
    PutFailed {
        key: String,
        #[snafu(source)]
        error: Box<dyn Error + Send + Sync>,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("get_object({key}) failed"))]
    GetFailed {
        key: String,
        #[snafu(source)]
        error: Box<dyn Error + Send + Sync>,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("delete_object({key}) failed"))]
    DeleteFailed {
        key: String,
        #[snafu(source)]
        error: Box<dyn Error + Send + Sync>,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("body read for {key} failed"))]
    BodyReadFailed {
        key: String,
        #[snafu(source)]
        error: ByteStreamError,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("create_multipart_upload({key}) failed"))]
    CreateMultipartFailed {
        key: String,
        #[snafu(source)]
        error: Box<dyn Error + Send + Sync>,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("upload_part({key}, part {part_number}) failed"))]
    UploadPartFailed {
        key: String,
        part_number: i32,
        #[snafu(source)]
        error: Box<dyn Error + Send + Sync>,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("complete_multipart_upload({key}) failed"))]
    CompleteMultipartFailed {
        key: String,
        #[snafu(source)]
        error: Box<dyn Error + Send + Sync>,
        #[snafu(implicit)]
        location: snafu::Location,
    },
}
