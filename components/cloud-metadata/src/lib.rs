//! Cloud vendor instance metadata (IMDS) host specification detection.
//!
//! Provides a unified [`CloudMetadataProvider`] trait and [`HostSpec`] model
//! across major cloud providers:
//! - AWS EC2 (IMDSv2 + IMDSv1 fallback)
//! - Google Cloud Platform (Compute Engine)
//! - Microsoft Azure (VM IMDS + Scheduled Events)
//! - Alibaba Cloud / Aliyun (ECS IMDSv2 + v1 fallback, including NIC bandwidth caps)
//! - Tencent Cloud (CVM IMDSv2 + v1 fallback)
//!
//! Use [`MetadataDetector::new()`] to probe all built-in providers concurrently
//! and automatically enrich missing hardware fields (`cpu_cores`,
//! `memory_total_bytes`, NIC link speed) from the local OS.

pub mod http;
pub mod local;
pub mod providers;

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream::{FuturesUnordered, StreamExt};
use serde::{Deserialize, Serialize};
use snafu::{Location, Snafu};
use snafu_virtstack::stack_trace_debug;

use crate::providers::{
    AliyunProvider, AwsProvider, AzureProvider, GcpProvider, TencentCloudProvider,
};

/// Default connect timeout for link-local IMDS endpoints (fast fail on bare-metal).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_millis(300);
/// Default request timeout for IMDS HTTP exchanges.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_millis(1000);

/// Errors returned by cloud metadata providers with SNAFU virtual stack traces.
#[derive(Snafu)]
#[snafu(visibility(pub(crate)))]
#[stack_trace_debug]
pub enum MetadataError {
    #[snafu(display("IMDS HTTP error: {message}"))]
    Http {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("IMDS timeout: {message}"))]
    Timeout {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("IMDS parse error: {message}"))]
    Parse {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("no cloud metadata provider configured for vendor {vendor}"))]
    UnsupportedVendor {
        vendor: CloudVendor,
        #[snafu(implicit)]
        location: Location,
    },
}

/// Supported cloud compute vendors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CloudVendor {
    Aws,
    Gcp,
    Azure,
    Aliyun,
    TencentCloud,
    #[default]
    Unknown,
}

impl fmt::Display for CloudVendor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Aws => "aws",
            Self::Gcp => "gcp",
            Self::Azure => "azure",
            Self::Aliyun => "aliyun",
            Self::TencentCloud => "tencentcloud",
            Self::Unknown => "unknown",
        };
        f.write_str(s)
    }
}

impl std::str::FromStr for CloudVendor {
    type Err = MetadataError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "aws" | "ec2" => Ok(Self::Aws),
            "gcp" | "gce" | "google" => Ok(Self::Gcp),
            "azure" => Ok(Self::Azure),
            "aliyun" | "alibaba" | "alibabacloud" => Ok(Self::Aliyun),
            "tencent" | "tencentcloud" | "qcloud" => Ok(Self::TencentCloud),
            other => ParseSnafu {
                message: format!(
                    "unknown cloud_vendor '{other}' (expected one of: aws, gcp, azure, aliyun, tencentcloud)"
                ),
            }
            .fail(),
        }
    }
}

/// Compute instance billing / preemption lifecycle model.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PricingModel {
    #[default]
    Unknown,
    OnDemand,
    Reserved,
    Spot,
}

/// Block storage attachment category.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskKind {
    #[default]
    Unknown,
    /// Network-attached cloud block storage (AWS EBS, Tencent CBS, Aliyun ESSD,
    /// GCP Persistent Disk, Azure Managed Disk).
    NetworkBlock,
    /// Ephemeral local NVMe / SSD attached directly to the hypervisor host.
    LocalSsd,
}

/// Attached disk descriptor reported by cloud IMDS.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskSpec {
    pub name: String,
    pub kind: DiskKind,
    pub size_bytes: Option<u64>,
}

/// Active spot-instance preemption or termination warning reported by IMDS.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpotInterruption {
    pub action: String,
    pub termination_time: Option<String>,
}

/// Normalized host hardware, topology, and lifecycle specification.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostSpec {
    pub vendor: CloudVendor,
    pub instance_id: String,
    pub instance_type: String,
    pub region: String,
    pub availability_zone: String,
    pub placement_group: Option<String>,
    pub private_ip: Option<String>,
    pub architecture: Option<String>,
    pub pricing_model: PricingModel,
    pub cpu_cores: Option<u16>,
    pub memory_total_bytes: Option<u64>,
    /// Sustainable NIC ingress bandwidth in bytes/sec (from IMDS or OS).
    pub nic_ingress_bytes_per_sec: Option<u64>,
    /// Sustainable NIC egress bandwidth in bytes/sec (from IMDS or OS).
    pub nic_egress_bytes_per_sec: Option<u64>,
    /// Attached block/local disks reported by IMDS.
    pub disks: Vec<DiskSpec>,
    /// Active spot interruption notice, if any.
    pub spot_interruption: Option<SpotInterruption>,
}

impl HostSpec {
    /// Returns `true` if any network-attached block disk (EBS/CBS/ESSD/PD) or
    /// local NVMe SSD is reported by IMDS.
    pub fn has_block_storage(&self) -> bool {
        !self.disks.is_empty()
    }

    /// Returns the symmetric NIC bandwidth in bytes/sec (conservative min of
    /// ingress and egress if both are present, or whichever is known).
    pub fn nic_bandwidth_bytes_per_sec(&self) -> Option<u64> {
        match (
            self.nic_ingress_bytes_per_sec,
            self.nic_egress_bytes_per_sec,
        ) {
            (Some(i), Some(e)) => Some(i.min(e)),
            (Some(i), None) => Some(i),
            (None, Some(e)) => Some(e),
            (None, None) => None,
        }
    }
}

/// Vendor-specific cloud instance metadata detector.
#[async_trait]
pub trait CloudMetadataProvider: Send + Sync {
    /// Cloud vendor handled by this provider.
    fn vendor(&self) -> CloudVendor;

    /// Fast probe returning `true` iff this vendor's IMDS endpoint responds
    /// with a valid vendor-identifying response.
    async fn probe(&self) -> bool;

    /// Fetch the normalized [`HostSpec`] from this vendor's IMDS endpoint.
    async fn detect(&self) -> Result<HostSpec, MetadataError>;

    /// Poll the lightweight spot preemption / termination notice endpoint.
    async fn spot_interruption(&self) -> Result<Option<SpotInterruption>, MetadataError> {
        Ok(None)
    }
}

/// Multi-cloud IMDS auto-detector that probes registered providers concurrently
/// and optionally enriches missing hardware specs from the local OS.
pub struct MetadataDetector {
    providers: Vec<Box<dyn CloudMetadataProvider>>,
    enrich_local: bool,
}

impl Default for MetadataDetector {
    fn default() -> Self {
        Self::new()
    }
}

impl MetadataDetector {
    /// Create a detector pre-loaded with AWS, GCP, Azure, Aliyun, and Tencent Cloud.
    pub fn new() -> Self {
        Self::with_timeouts(DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
    }

    /// Create a detector with custom connect/request timeouts for all built-in providers.
    pub fn with_timeouts(connect_timeout: Duration, request_timeout: Duration) -> Self {
        Self::with_providers(vec![
            Box::new(AwsProvider::with_endpoint(
                providers::aws::DEFAULT_AWS_ENDPOINT,
                connect_timeout,
                request_timeout,
            )),
            Box::new(GcpProvider::with_endpoint(
                providers::gcp::DEFAULT_GCP_ENDPOINT,
                connect_timeout,
                request_timeout,
            )),
            Box::new(AzureProvider::with_endpoint(
                providers::azure::DEFAULT_AZURE_ENDPOINT,
                connect_timeout,
                request_timeout,
            )),
            Box::new(AliyunProvider::with_endpoint(
                providers::aliyun::DEFAULT_ALIYUN_ENDPOINT,
                connect_timeout,
                request_timeout,
            )),
            Box::new(TencentCloudProvider::with_endpoint(
                providers::tencent::DEFAULT_TENCENT_ENDPOINT,
                connect_timeout,
                request_timeout,
            )),
        ])
    }

    /// Construct a detector with a custom set of providers (useful for tests or
    /// adding private/additional cloud vendors).
    pub fn with_providers(providers: Vec<Box<dyn CloudMetadataProvider>>) -> Self {
        Self {
            providers,
            enrich_local: true,
        }
    }

    /// Control whether missing CPU, memory, and NIC fields are filled from the
    /// local OS after IMDS detection (enabled by default).
    pub fn with_local_enrichment(mut self, enabled: bool) -> Self {
        self.enrich_local = enabled;
        self
    }

    /// Probe all registered cloud providers concurrently and return as soon as
    /// the first matching provider succeeds, or `None` when not running on a
    /// recognized cloud.
    pub async fn detect(&self) -> Option<HostSpec> {
        let mut probes: FuturesUnordered<_> = self
            .providers
            .iter()
            .enumerate()
            .map(|(idx, provider)| async move { (idx, provider.probe().await) })
            .collect();

        while let Some((idx, matched)) = probes.next().await {
            if !matched {
                continue;
            }
            let provider = &self.providers[idx];
            match provider.detect().await {
                Ok(mut spec) => {
                    if self.enrich_local {
                        local::enrich_from_local_os(&mut spec);
                    }
                    return Some(spec);
                }
                Err(err) => {
                    log::debug!(
                        "cloud metadata provider '{}' probed true but detect() failed: {err}",
                        provider.vendor()
                    );
                }
            }
        }
        None
    }

    /// Detect metadata using a specific vendor provider directly (no cross-cloud probing).
    pub async fn detect_for_vendor(&self, vendor: CloudVendor) -> Result<HostSpec, MetadataError> {
        let provider = self
            .providers
            .iter()
            .find(|p| p.vendor() == vendor)
            .ok_or_else(|| UnsupportedVendorSnafu { vendor }.build())?;
        let mut spec = provider.detect().await?;
        if self.enrich_local {
            local::enrich_from_local_os(&mut spec);
        }
        Ok(spec)
    }

    /// Detect local OS hardware specification when no cloud IMDS is available.
    pub fn detect_local_only() -> HostSpec {
        let mut spec = HostSpec {
            vendor: CloudVendor::Unknown,
            ..Default::default()
        };
        local::enrich_from_local_os(&mut spec);
        spec
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    type HandlerFn =
        Arc<dyn Fn(&str, &str, &HashMap<String, String>) -> (u16, String) + Send + Sync>;

    async fn spawn_mock_imds(handler: HandlerFn) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let h = Arc::clone(&handler);
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let Ok(n) = sock.read(&mut buf).await else {
                        return;
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let mut lines = req.split("\r\n");
                    let first = lines.next().unwrap_or("");
                    let mut parts = first.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("");
                    let mut headers = HashMap::new();
                    for line in lines {
                        if let Some((k, v)) = line.split_once(':') {
                            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                        }
                    }
                    let (status, body) = h(method, path, &headers);
                    let reason = match status {
                        200 => "OK",
                        401 => "Unauthorized",
                        403 => "Forbidden",
                        404 => "Not Found",
                        _ => "Error",
                    };
                    let resp = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn aws_imdsv2_detects_spot_spec_ebs_and_interruption() {
        let (url, handle) = spawn_mock_imds(Arc::new(|method, path, headers| {
            if method == "PUT" && path == "/latest/api/token" {
                assert_eq!(
                    headers
                        .get("x-aws-ec2-metadata-token-ttl-seconds")
                        .map(String::as_str),
                    Some("60")
                );
                return (200, "aws-tok-123".into());
            }
            if headers.get("x-aws-ec2-metadata-token").map(String::as_str) != Some("aws-tok-123") {
                return (401, "missing token".into());
            }
            match path {
                "/latest/dynamic/instance-identity/document" => (
                    200,
                    r#"{"instanceId":"i-0abc","instanceType":"c7g.4xlarge","region":"us-west-2","availabilityZone":"us-west-2b","architecture":"arm64","privateIp":"10.0.1.5"}"#
                        .into(),
                ),
                "/latest/meta-data/instance-life-cycle" => (200, "spot".into()),
                "/latest/meta-data/placement/group-name" => (200, "pg-spread-1".into()),
                "/latest/meta-data/block-device-mapping/" => (200, "ami\nebs1\nephemeral0\n".into()),
                "/latest/meta-data/spot/instance-action" => (
                    200,
                    r#"{"action":"terminate","time":"2026-12-22T13:30:00Z"}"#.into(),
                ),
                _ => (404, String::new()),
            }
        }))
        .await;

        let provider = AwsProvider::with_endpoint(
            &url,
            Duration::from_millis(500),
            Duration::from_millis(500),
        );
        assert!(provider.probe().await);
        let spec = provider.detect().await.unwrap();
        assert_eq!(spec.vendor, CloudVendor::Aws);
        assert_eq!(spec.instance_id, "i-0abc");
        assert_eq!(spec.instance_type, "c7g.4xlarge");
        assert_eq!(spec.region, "us-west-2");
        assert_eq!(spec.availability_zone, "us-west-2b");
        assert_eq!(spec.placement_group.as_deref(), Some("pg-spread-1"));
        assert_eq!(spec.architecture.as_deref(), Some("arm64"));
        assert_eq!(spec.pricing_model, PricingModel::Spot);
        assert_eq!(spec.disks.len(), 3);
        assert_eq!(spec.disks[1].kind, DiskKind::NetworkBlock);
        assert_eq!(spec.disks[2].kind, DiskKind::LocalSsd);
        assert_eq!(
            spec.spot_interruption,
            Some(SpotInterruption {
                action: "terminate".into(),
                termination_time: Some("2026-12-22T13:30:00Z".into()),
            })
        );
        handle.abort();
    }

    #[tokio::test]
    async fn tencent_cloud_cvm_detects_spotpaid_zone_and_cbs_volumes() {
        let (url, handle) = spawn_mock_imds(Arc::new(|method, path, headers| {
            if method == "PUT" && path == "/latest/api/token" {
                assert_eq!(
                    headers
                        .get("x-tc-metadata-token-ttl-seconds")
                        .map(String::as_str),
                    Some("60")
                );
                return (200, "tc-tok-456".into());
            }
            if headers.get("x-tc-metadata-token").map(String::as_str) != Some("tc-tok-456") {
                return (401, String::new());
            }
            match path {
                "/latest/meta-data/instance-id" => (200, "ins-9f8e7d6c".into()),
                "/latest/meta-data/instance/instance-type" => (200, "SA5.4XLARGE32".into()),
                "/latest/meta-data/placement/region" => (200, "ap-guangzhou".into()),
                "/latest/meta-data/placement/zone" => (200, "ap-guangzhou-3".into()),
                "/latest/meta-data/local-ipv4" => (200, "10.2.3.4".into()),
                "/latest/meta-data/instance/instance-charge-type" => (200, "SPOTPAID".into()),
                "/latest/meta-data/volumes/" => (200, "disk-abc123/\nlocal-nvme0/\n".into()),
                _ => (404, String::new()),
            }
        }))
        .await;

        let provider = TencentCloudProvider::with_endpoint(
            &url,
            Duration::from_millis(500),
            Duration::from_millis(500),
        );
        assert!(provider.probe().await);
        let spec = provider.detect().await.unwrap();
        assert_eq!(spec.vendor, CloudVendor::TencentCloud);
        assert_eq!(spec.instance_id, "ins-9f8e7d6c");
        assert_eq!(spec.instance_type, "SA5.4XLARGE32");
        assert_eq!(spec.region, "ap-guangzhou");
        assert_eq!(spec.availability_zone, "ap-guangzhou-3");
        assert_eq!(spec.pricing_model, PricingModel::Spot);
        assert_eq!(spec.disks.len(), 2);
        assert_eq!(spec.disks[0].kind, DiskKind::NetworkBlock);
        assert_eq!(spec.disks[1].kind, DiskKind::LocalSsd);
        assert!(spec.spot_interruption.is_none());
        handle.abort();
    }

    #[tokio::test]
    async fn aliyun_ecs_detects_nic_bandwidth_caps_and_spot_notice() {
        let (url, handle) = spawn_mock_imds(Arc::new(|method, path, _headers| {
            // Simulate IMDSv1 fallback (token endpoint returns 404).
            if method == "PUT" {
                return (404, String::new());
            }
            match path {
                "/latest/meta-data/instance-id" => (200, "i-bp12345".into()),
                "/latest/meta-data/instance/instance-type" => (200, "ecs.c7.2xlarge".into()),
                "/latest/meta-data/region-id" => (200, "cn-hangzhou".into()),
                "/latest/meta-data/zone-id" => (200, "cn-hangzhou-h".into()),
                "/latest/meta-data/private-ipv4" => (200, "172.16.0.9".into()),
                // 4_000_000 kbps = 500_000_000 bytes/sec
                "/latest/meta-data/instance/max-netbw-ingress" => (200, "4000000".into()),
                "/latest/meta-data/instance/max-netbw-egress" => (200, "8000000".into()),
                "/latest/meta-data/instance/spot/termination-time" => {
                    (200, "2026-12-22T14:00:00Z".into())
                }
                "/latest/meta-data/disks/" => (200, "d-bp111/\n".into()),
                _ => (404, String::new()),
            }
        }))
        .await;

        let provider = AliyunProvider::with_endpoint(
            &url,
            Duration::from_millis(500),
            Duration::from_millis(500),
        );
        assert!(provider.probe().await);
        let spec = provider.detect().await.unwrap();
        assert_eq!(spec.vendor, CloudVendor::Aliyun);
        assert_eq!(spec.instance_type, "ecs.c7.2xlarge");
        assert_eq!(spec.availability_zone, "cn-hangzhou-h");
        assert_eq!(spec.pricing_model, PricingModel::Spot);
        assert_eq!(spec.nic_ingress_bytes_per_sec, Some(500_000_000));
        assert_eq!(spec.nic_egress_bytes_per_sec, Some(1_000_000_000));
        assert_eq!(spec.nic_bandwidth_bytes_per_sec(), Some(500_000_000));
        assert!(spec.spot_interruption.is_some());
        assert_eq!(spec.disks.len(), 1);
        handle.abort();
    }

    #[tokio::test]
    async fn gcp_detects_recursive_instance_spot_and_local_ssd() {
        let (url, handle) = spawn_mock_imds(Arc::new(|_method, path, headers| {
            if headers.get("metadata-flavor").map(String::as_str) != Some("Google") {
                return (403, String::new());
            }
            match path {
                "/computeMetadata/v1/instance/zone" => {
                    (200, "projects/123/zones/us-central1-a".into())
                }
                "/computeMetadata/v1/instance/?recursive=true" => (
                    200,
                    r#"{
                        "id": 987654321,
                        "name": "en-spot-1",
                        "machineType": "projects/123/machineTypes/n2-standard-8",
                        "zone": "projects/123/zones/us-central1-a",
                        "preempted": false,
                        "scheduling": {"preemptible": true, "provisioningModel": "SPOT"},
                        "networkInterfaces": [{"ip": "10.128.0.2"}],
                        "disks": [
                            {"deviceName": "boot", "type": "PERSISTENT"},
                            {"deviceName": "local-ssd-0", "type": "LOCAL-SSD"}
                        ]
                    }"#
                    .into(),
                ),
                _ => (404, String::new()),
            }
        }))
        .await;

        let provider = GcpProvider::with_endpoint(
            &url,
            Duration::from_millis(500),
            Duration::from_millis(500),
        );
        assert!(provider.probe().await);
        let spec = provider.detect().await.unwrap();
        assert_eq!(spec.vendor, CloudVendor::Gcp);
        assert_eq!(spec.instance_id, "987654321");
        assert_eq!(spec.instance_type, "n2-standard-8");
        assert_eq!(spec.region, "us-central1");
        assert_eq!(spec.availability_zone, "us-central1-a");
        assert_eq!(spec.pricing_model, PricingModel::Spot);
        assert_eq!(spec.disks.len(), 2);
        assert_eq!(spec.disks[0].kind, DiskKind::NetworkBlock);
        assert_eq!(spec.disks[1].kind, DiskKind::LocalSsd);
        assert!(spec.spot_interruption.is_none());
        handle.abort();
    }

    #[tokio::test]
    async fn azure_detects_spot_vm_managed_disks_and_preempt_event() {
        let (url, handle) = spawn_mock_imds(Arc::new(|_method, path, headers| {
            if headers.get("metadata").map(String::as_str) != Some("true") {
                return (400, String::new());
            }
            match path {
                "/metadata/instance?api-version=2021-02-01" => (
                    200,
                    r#"{
                        "compute": {
                            "vmId": "vm-uuid-1",
                            "vmSize": "Standard_D8s_v5",
                            "location": "eastus",
                            "zone": "2",
                            "placementGroupId": "pg-az-1",
                            "priority": "Spot",
                            "storageProfile": {
                                "dataDisks": [
                                    {"name": "journal-disk-0", "diskSizeGB": 128},
                                    {"name": "journal-disk-1", "diskSizeGB": "256"}
                                ]
                            }
                        },
                        "network": {
                            "interface": [{"ipv4": {"ipAddress": [{"privateIpAddress": "10.1.0.8"}]}}]
                        }
                    }"#
                    .into(),
                ),
                "/metadata/scheduledevents?api-version=2020-07-01" => (
                    200,
                    r#"{"Events":[{"EventType":"Preempt","NotBefore":"Tue, 22 Dec 2026 14:15:00 GMT"}]}"#
                        .into(),
                ),
                _ => (404, String::new()),
            }
        }))
        .await;

        let provider = AzureProvider::with_endpoint(
            &url,
            Duration::from_millis(500),
            Duration::from_millis(500),
        );
        assert!(provider.probe().await);
        let spec = provider.detect().await.unwrap();
        assert_eq!(spec.vendor, CloudVendor::Azure);
        assert_eq!(spec.instance_id, "vm-uuid-1");
        assert_eq!(spec.instance_type, "Standard_D8s_v5");
        assert_eq!(spec.region, "eastus");
        assert_eq!(spec.availability_zone, "eastus-2");
        assert_eq!(spec.placement_group.as_deref(), Some("pg-az-1"));
        assert_eq!(spec.pricing_model, PricingModel::Spot);
        assert_eq!(spec.disks.len(), 2);
        assert_eq!(spec.disks[0].size_bytes, Some(128 * 1024 * 1024 * 1024));
        assert_eq!(spec.disks[1].size_bytes, Some(256 * 1024 * 1024 * 1024));
        assert!(spec.spot_interruption.is_some());
        handle.abort();
    }

    #[tokio::test]
    async fn detector_auto_selects_matching_vendor_and_enriches_local_os_fields() {
        let (gcp_url, handle) = spawn_mock_imds(Arc::new(|_method, path, headers| {
            if headers.get("metadata-flavor").map(String::as_str) != Some("Google") {
                return (404, String::new());
            }
            match path {
                "/computeMetadata/v1/instance/zone" => {
                    (200, "projects/1/zones/asia-east1-b".into())
                }
                "/computeMetadata/v1/instance/?recursive=true" => (
                    200,
                    r#"{"id":"42","machineType":"projects/1/machineTypes/e2-standard-4","zone":"projects/1/zones/asia-east1-b"}"#
                        .into(),
                ),
                _ => (404, String::new()),
            }
        }))
        .await;

        // Point AWS/Azure/Tencent at closed localhost port 1 to verify concurrent
        // probing ignores unreachable providers and picks GCP cleanly.
        let detector = MetadataDetector::with_providers(vec![
            Box::new(AwsProvider::with_endpoint(
                "http://127.0.0.1:1",
                Duration::from_millis(100),
                Duration::from_millis(100),
            )),
            Box::new(GcpProvider::with_endpoint(
                &gcp_url,
                Duration::from_millis(500),
                Duration::from_millis(500),
            )),
        ]);

        let spec = detector.detect().await.expect("must detect GCP");
        assert_eq!(spec.vendor, CloudVendor::Gcp);
        assert_eq!(spec.availability_zone, "asia-east1-b");
        assert!(spec.cpu_cores.is_some_and(|c| c >= 1));
        assert!(spec.architecture.is_some());
        handle.abort();
    }

    #[test]
    fn parses_cloud_vendor_names_case_insensitively() {
        assert_eq!("aws".parse::<CloudVendor>().unwrap(), CloudVendor::Aws);
        assert_eq!("GCP".parse::<CloudVendor>().unwrap(), CloudVendor::Gcp);
        assert_eq!("azure".parse::<CloudVendor>().unwrap(), CloudVendor::Azure);
        assert_eq!(
            "aliyun".parse::<CloudVendor>().unwrap(),
            CloudVendor::Aliyun
        );
        assert_eq!(
            "tencentcloud".parse::<CloudVendor>().unwrap(),
            CloudVendor::TencentCloud
        );
        assert_eq!(
            "tencent".parse::<CloudVendor>().unwrap(),
            CloudVendor::TencentCloud
        );
        assert!("".parse::<CloudVendor>().is_err());
        assert!("other".parse::<CloudVendor>().is_err());
    }

    #[test]
    fn parses_proc_meminfo_and_sysfs_nic_speed() {
        let meminfo = "MemTotal:       32768000 kB\nMemFree:         1024000 kB\n";
        assert_eq!(
            local::parse_proc_meminfo_total(meminfo),
            Some(32_768_000 * 1024)
        );
        let dir = std::env::temp_dir().join(format!("ls-cloud-meta-nic-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mk = |name: &str, state: &str, speed: &str| {
            let p = dir.join(name);
            std::fs::create_dir_all(&p).unwrap();
            std::fs::write(p.join("operstate"), state).unwrap();
            std::fs::write(p.join("speed"), speed).unwrap();
        };
        mk("lo", "unknown", "100000");
        mk("docker0", "up", "100000");
        mk("eth0", "down", "25000");
        mk("eth1", "up", "-1");
        mk("ens5", "up", "10000");
        assert_eq!(
            local::detect_nic_bandwidth_from_sysfs(&dir),
            Some(1_250_000_000)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
