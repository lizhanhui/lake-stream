//! Alibaba Cloud (Aliyun) ECS Instance Metadata Service (IMDSv2 with v1 fallback).
//!
//! Reference: <https://www.alibabacloud.com/help/en/ecs/user-guide/view-instance-metadata>

use std::time::Duration;

use async_trait::async_trait;

use crate::http::ImdsHttpClient;
use crate::{
    CloudMetadataProvider, CloudVendor, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, DiskKind,
    DiskSpec, HostSpec, HttpSnafu, MetadataError, PricingModel, SpotInterruption,
};

pub const DEFAULT_ALIYUN_ENDPOINT: &str = "http://100.100.100.200";
const TOKEN_PATH: &str = "/latest/api/token";
const TOKEN_TTL_HEADER: &str = "X-aliyun-ecs-metadata-token-ttl-seconds";
const TOKEN_HEADER: &str = "X-aliyun-ecs-metadata-token";

/// Alibaba Cloud ECS IMDS provider.
#[derive(Clone, Debug)]
pub struct AliyunProvider {
    client: ImdsHttpClient,
}

impl Default for AliyunProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl AliyunProvider {
    pub fn new() -> Self {
        Self::with_endpoint(
            DEFAULT_ALIYUN_ENDPOINT,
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

    /// Aliyun exposes `max-netbw-ingress` and `max-netbw-egress` in kbps.
    fn parse_kbps_to_bytes_per_sec(raw: Option<String>) -> Option<u64> {
        let kbps: u64 = raw?.trim().parse().ok()?;
        (kbps > 0).then(|| kbps.saturating_mul(1_000) / 8)
    }
}

#[async_trait]
impl CloudMetadataProvider for AliyunProvider {
    fn vendor(&self) -> CloudVendor {
        CloudVendor::Aliyun
    }

    async fn probe(&self) -> bool {
        let owned = self.auth_headers().await;
        let headers: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
        matches!(
            self.client
                .get_optional_text("/latest/meta-data/region-id", &headers)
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
                    message: "Aliyun IMDS missing instance-id".to_owned(),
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
            .get_optional_text("/latest/meta-data/region-id", &headers)
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        let availability_zone = self
            .client
            .get_optional_text("/latest/meta-data/zone-id", &headers)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| region.clone());
        let private_ip = self
            .client
            .get_optional_text("/latest/meta-data/private-ipv4", &headers)
            .await
            .ok()
            .flatten();

        // Aliyun IMDS directly exposes NIC ingress/egress caps in kbps.
        let nic_ingress_bytes_per_sec = Self::parse_kbps_to_bytes_per_sec(
            self.client
                .get_optional_text("/latest/meta-data/instance/max-netbw-ingress", &headers)
                .await
                .ok()
                .flatten(),
        );
        let nic_egress_bytes_per_sec = Self::parse_kbps_to_bytes_per_sec(
            self.client
                .get_optional_text("/latest/meta-data/instance/max-netbw-egress", &headers)
                .await
                .ok()
                .flatten(),
        );

        let spot_time = self
            .client
            .get_optional_text("/latest/meta-data/instance/spot/termination-time", &headers)
            .await
            .ok()
            .flatten();
        let pricing_model = if spot_time.is_some() {
            PricingModel::Spot
        } else {
            PricingModel::Unknown
        };
        let spot_interruption = spot_time.map(|time| SpotInterruption {
            action: "terminate".to_owned(),
            termination_time: Some(time),
        });

        let disks = match self
            .client
            .get_optional_text("/latest/meta-data/disks/", &headers)
            .await
            .ok()
            .flatten()
        {
            Some(list) => list
                .lines()
                .map(|line| line.trim().trim_end_matches('/'))
                .filter(|line| !line.is_empty())
                .map(|name| DiskSpec {
                    name: name.to_owned(),
                    kind: DiskKind::NetworkBlock,
                    size_bytes: None,
                })
                .collect(),
            None => Vec::new(),
        };

        Ok(HostSpec {
            vendor: CloudVendor::Aliyun,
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
            nic_ingress_bytes_per_sec,
            nic_egress_bytes_per_sec,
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
