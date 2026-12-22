//! Tencent Cloud CVM Instance Metadata Service (IMDSv2 with v1 fallback).
//!
//! Reference: <https://www.tencentcloud.com/zh/document/product/213/4934>

use std::time::Duration;

use async_trait::async_trait;

use crate::http::ImdsHttpClient;
use crate::{
    CloudMetadataProvider, CloudVendor, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, DiskKind,
    DiskSpec, HostSpec, HttpSnafu, MetadataError, PricingModel, SpotInterruption,
};

/// Link-local IP of `metadata.tencentyun.com` (avoids DNS dependency at boot).
pub const DEFAULT_TENCENT_ENDPOINT: &str = "http://169.254.0.23";
const TOKEN_PATH: &str = "/latest/api/token";
const TOKEN_TTL_HEADER: &str = "X-TC-Metadata-Token-TTL-Seconds";
const TOKEN_HEADER: &str = "X-TC-Metadata-Token";

/// Tencent Cloud CVM IMDS provider.
#[derive(Clone, Debug)]
pub struct TencentCloudProvider {
    client: ImdsHttpClient,
}

impl Default for TencentCloudProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl TencentCloudProvider {
    pub fn new() -> Self {
        Self::with_endpoint(
            DEFAULT_TENCENT_ENDPOINT,
            DEFAULT_CONNECT_TIMEOUT,
            DEFAULT_REQUEST_TIMEOUT,
        )
    }

    pub fn with_endpoint(
        base_url: &str,
        connect_timeout: Duration,
        request_timeout: Duration,
    ) -> Self {
        Self {
            client: ImdsHttpClient::new(base_url, connect_timeout, request_timeout),
        }
    }

    async fn auth_headers(&self) -> Vec<(&'static str, String)> {
        let Ok(resp) = self
            .client
            .put(TOKEN_PATH, &[(TOKEN_TTL_HEADER, "60")])
            .await
        else {
            return Vec::new();
        };
        if resp.status == 200 {
            let tok = resp.text();
            if !tok.is_empty() {
                return vec![(TOKEN_HEADER, tok)];
            }
        }
        Vec::new()
    }
}

#[async_trait]
impl CloudMetadataProvider for TencentCloudProvider {
    fn vendor(&self) -> CloudVendor {
        CloudVendor::TencentCloud
    }

    async fn probe(&self) -> bool {
        let owned = self.auth_headers().await;
        let headers: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
        matches!(
            self.client
                .get_optional_text("/latest/meta-data/placement/zone", &headers)
                .await,
            Ok(Some(_))
        )
    }

    async fn detect(&self) -> Result<HostSpec, MetadataError> {
        let owned = self.auth_headers().await;
        let headers: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();

        let instance_id = self
            .client
            .get_optional_text("/latest/meta-data/instance-id", &headers)
            .await?
            .ok_or_else(|| {
                HttpSnafu {
                    message: "Tencent Cloud IMDS missing instance-id".to_owned(),
                }
                .build()
            })?;
        let instance_type = self
            .client
            .get_optional_text("/latest/meta-data/instance/instance-type", &headers)
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        let region = self
            .client
            .get_optional_text("/latest/meta-data/placement/region", &headers)
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        let availability_zone = self
            .client
            .get_optional_text("/latest/meta-data/placement/zone", &headers)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| region.clone());
        let private_ip = self
            .client
            .get_optional_text("/latest/meta-data/local-ipv4", &headers)
            .await
            .ok()
            .flatten();

        let charge_type = self
            .client
            .get_optional_text("/latest/meta-data/instance/instance-charge-type", &headers)
            .await
            .ok()
            .flatten();
        let pricing_model = match charge_type.as_deref() {
            Some("SPOTPAID") => PricingModel::Spot,
            Some("PREPAID") => PricingModel::Reserved,
            Some("POSTPAID_BY_HOUR") => PricingModel::OnDemand,
            _ => PricingModel::Unknown,
        };

        let spot_interruption = self
            .client
            .get_optional_text("/latest/meta-data/instance/spot/termination-time", &headers)
            .await
            .ok()
            .flatten()
            .map(|time| SpotInterruption {
                action: "terminate".to_owned(),
                termination_time: Some(time),
            });

        let disks = match self
            .client
            .get_optional_text("/latest/meta-data/volumes/", &headers)
            .await
            .ok()
            .flatten()
        {
            Some(list) => list
                .lines()
                .map(|line| line.trim().trim_end_matches('/'))
                .filter(|line| !line.is_empty())
                .map(|name| {
                    let kind = if name.starts_with("disk-") {
                        DiskKind::NetworkBlock
                    } else if name.contains("local") || name.contains("nvme") {
                        DiskKind::LocalSsd
                    } else {
                        DiskKind::Unknown
                    };
                    DiskSpec {
                        name: name.to_owned(),
                        kind,
                        size_bytes: None,
                    }
                })
                .collect(),
            None => Vec::new(),
        };

        Ok(HostSpec {
            vendor: CloudVendor::TencentCloud,
            instance_id,
            instance_type,
            region,
            availability_zone,
            placement_group: None,
            private_ip,
            architecture: None,
            pricing_model,
            cpu_cores: None,
            memory_total_bytes: None,
            nic_ingress_bytes_per_sec: None,
            nic_egress_bytes_per_sec: None,
            disks,
            spot_interruption,
        })
    }

    async fn spot_interruption(&self) -> Result<Option<SpotInterruption>, MetadataError> {
        let owned = self.auth_headers().await;
        let headers: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let time = self
            .client
            .get_optional_text("/latest/meta-data/instance/spot/termination-time", &headers)
            .await?;
        Ok(time.map(|t| SpotInterruption {
            action: "terminate".to_owned(),
            termination_time: Some(t),
        }))
    }
}
