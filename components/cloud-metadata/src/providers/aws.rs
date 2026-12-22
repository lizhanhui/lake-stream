//! AWS EC2 Instance Metadata Service (IMDSv2 with IMDSv1 fallback).
//!
//! Reference: <https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-instance-metadata.html>

use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;

use crate::http::ImdsHttpClient;
use crate::{
    CloudMetadataProvider, CloudVendor, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, DiskKind,
    DiskSpec, HostSpec, HttpSnafu, MetadataError, ParseSnafu, PricingModel, SpotInterruption,
};

pub const DEFAULT_AWS_ENDPOINT: &str = "http://169.254.169.254";
const TOKEN_PATH: &str = "/latest/api/token";
const TOKEN_TTL_HEADER: &str = "X-aws-ec2-metadata-token-ttl-seconds";
const TOKEN_HEADER: &str = "X-aws-ec2-metadata-token";

/// AWS EC2 IMDS provider.
#[derive(Clone, Debug)]
pub struct AwsProvider {
    client: ImdsHttpClient,
}

impl Default for AwsProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl AwsProvider {
    pub fn new() -> Self {
        Self::with_endpoint(
            DEFAULT_AWS_ENDPOINT,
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

    async fn fetch_token(&self) -> Option<String> {
        let resp = self
            .client
            .put(TOKEN_PATH, &[(TOKEN_TTL_HEADER, "60")])
            .await
            .ok()?;
        (resp.status == 200)
            .then(|| resp.text())
            .filter(|t| !t.is_empty())
    }

    async fn auth_headers(&self) -> Vec<(&'static str, String)> {
        match self.fetch_token().await {
            Some(tok) => vec![(TOKEN_HEADER, tok)],
            None => Vec::new(),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdentityDocument {
    instance_id: String,
    instance_type: String,
    region: String,
    availability_zone: String,
    #[serde(default)]
    architecture: Option<String>,
    #[serde(default)]
    private_ip: Option<String>,
}

#[derive(Deserialize)]
struct AwsSpotAction {
    action: String,
    #[serde(default)]
    time: Option<String>,
}

#[async_trait]
impl CloudMetadataProvider for AwsProvider {
    fn vendor(&self) -> CloudVendor {
        CloudVendor::Aws
    }

    async fn probe(&self) -> bool {
        let owned = self.auth_headers().await;
        let headers: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
        match self
            .client
            .get("/latest/dynamic/instance-identity/document", &headers)
            .await
        {
            Ok(resp) if resp.status == 200 => {
                serde_json::from_slice::<IdentityDocument>(&resp.body).is_ok()
            }
            _ => false,
        }
    }

    async fn detect(&self) -> Result<HostSpec, MetadataError> {
        let owned = self.auth_headers().await;
        let headers: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (*k, v.as_str())).collect();

        let doc_resp = self
            .client
            .get("/latest/dynamic/instance-identity/document", &headers)
            .await?;
        if doc_resp.status != 200 {
            return HttpSnafu {
                message: format!("AWS identity document returned HTTP {}", doc_resp.status),
            }
            .fail();
        }
        let doc: IdentityDocument = serde_json::from_slice(&doc_resp.body).map_err(|e| {
            ParseSnafu {
                message: format!("parse AWS identity document: {e}"),
            }
            .build()
        })?;

        let lifecycle = self
            .client
            .get_optional_text("/latest/meta-data/instance-life-cycle", &headers)
            .await
            .ok()
            .flatten();
        let pricing_model = match lifecycle.as_deref() {
            Some("spot") => PricingModel::Spot,
            Some("on-demand") => PricingModel::OnDemand,
            Some("scheduled" | "capacity-block") => PricingModel::Reserved,
            _ => PricingModel::Unknown,
        };

        let placement_group = self
            .client
            .get_optional_text("/latest/meta-data/placement/group-name", &headers)
            .await
            .ok()
            .flatten();

        let disks = match self
            .client
            .get_optional_text("/latest/meta-data/block-device-mapping/", &headers)
            .await
            .ok()
            .flatten()
        {
            Some(list) => list
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .map(|name| {
                    let kind = if name.starts_with("ephemeral") {
                        DiskKind::LocalSsd
                    } else if name.starts_with("ebs") || name == "root" || name == "ami" {
                        DiskKind::NetworkBlock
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

        let spot_interruption = self.spot_interruption_with_headers(&headers).await;

        Ok(HostSpec {
            vendor: CloudVendor::Aws,
            instance_id: doc.instance_id,
            instance_type: doc.instance_type,
            region: doc.region,
            availability_zone: doc.availability_zone,
            placement_group,
            private_ip: doc.private_ip,
            architecture: doc.architecture,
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
        Ok(self.spot_interruption_with_headers(&headers).await)
    }
}

impl AwsProvider {
    async fn spot_interruption_with_headers(
        &self,
        headers: &[(&str, &str)],
    ) -> Option<SpotInterruption> {
        let resp = self
            .client
            .get("/latest/meta-data/spot/instance-action", headers)
            .await
            .ok()?;
        if resp.status != 200 {
            return None;
        }
        let parsed: AwsSpotAction = serde_json::from_slice(&resp.body).ok()?;
        Some(SpotInterruption {
            action: parsed.action,
            termination_time: parsed.time,
        })
    }
}
