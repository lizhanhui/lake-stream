//! Google Cloud Platform (GCP) Compute Engine Instance Metadata Service.
//!
//! Reference: <https://cloud.google.com/compute/docs/metadata/overview>

use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;

use crate::http::ImdsHttpClient;
use crate::{
    CloudMetadataProvider, CloudVendor, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, DiskKind,
    DiskSpec, HostSpec, HttpSnafu, MetadataError, ParseSnafu, PricingModel, SpotInterruption,
};

pub const DEFAULT_GCP_ENDPOINT: &str = "http://169.254.169.254";
const FLAVOR_HEADERS: &[(&str, &str)] = &[("Metadata-Flavor", "Google")];

/// GCP Compute Engine IMDS provider.
#[derive(Clone, Debug)]
pub struct GcpProvider {
    client: ImdsHttpClient,
}

impl Default for GcpProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl GcpProvider {
    pub fn new() -> Self {
        Self::with_endpoint(
            DEFAULT_GCP_ENDPOINT,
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
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcpInstance {
    #[serde(default)]
    id: serde_json::Value,
    #[serde(default)]
    name: String,
    #[serde(default)]
    machine_type: String,
    #[serde(default)]
    zone: String,
    #[serde(default, deserialize_with = "deserialize_opt_bool")]
    preempted: Option<bool>,
    #[serde(default)]
    scheduling: GcpScheduling,
    #[serde(default)]
    network_interfaces: Vec<GcpNetworkInterface>,
    #[serde(default)]
    disks: Vec<GcpDisk>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcpScheduling {
    /// GCP recursive instance JSON returns `preemptible` as a boolean (and
    /// some mock/older endpoints return `"TRUE"`/`"FALSE"` strings).
    #[serde(default, deserialize_with = "deserialize_opt_bool")]
    preemptible: Option<bool>,
    #[serde(default)]
    provisioning_model: Option<String>,
}

fn deserialize_opt_bool<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    match val {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Bool(b)) => Ok(Some(b)),
        Some(serde_json::Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "true" => Ok(Some(true)),
            "false" | "" => Ok(Some(false)),
            other => Err(serde::de::Error::custom(format!(
                "expected boolean or TRUE/FALSE string, got '{other}'"
            ))),
        },
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected boolean or string, got {other}"
        ))),
    }
}

#[derive(Deserialize)]
struct GcpNetworkInterface {
    #[serde(default)]
    ip: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GcpDisk {
    #[serde(default)]
    device_name: String,
    #[serde(default, rename = "type")]
    disk_type: String,
}

fn last_segment(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn region_from_zone(zone: &str) -> String {
    zone.rsplit_once('-')
        .map_or_else(|| zone.to_owned(), |(region, _)| region.to_owned())
}

#[async_trait]
impl CloudMetadataProvider for GcpProvider {
    fn vendor(&self) -> CloudVendor {
        CloudVendor::Gcp
    }

    async fn probe(&self) -> bool {
        matches!(
            self.client
                .get("/computeMetadata/v1/instance/zone", FLAVOR_HEADERS)
                .await,
            Ok(resp) if resp.status == 200 && resp.text().contains("/zones/")
        )
    }

    async fn detect(&self) -> Result<HostSpec, MetadataError> {
        let resp = self
            .client
            .get(
                "/computeMetadata/v1/instance/?recursive=true",
                FLAVOR_HEADERS,
            )
            .await?;
        if resp.status != 200 {
            return HttpSnafu {
                message: format!("GCP instance metadata returned HTTP {}", resp.status),
            }
            .fail();
        }
        let inst: GcpInstance = serde_json::from_slice(&resp.body).map_err(|e| {
            ParseSnafu {
                message: format!("parse GCP instance metadata: {e}"),
            }
            .build()
        })?;

        let instance_id = match &inst.id {
            serde_json::Value::Number(n) => n.to_string(),
            serde_json::Value::String(s) if !s.is_empty() => s.clone(),
            _ => inst.name.clone(),
        };
        let instance_type = last_segment(&inst.machine_type).to_owned();
        let availability_zone = last_segment(&inst.zone).to_owned();
        let region = region_from_zone(&availability_zone);

        let is_spot = inst
            .scheduling
            .provisioning_model
            .as_deref()
            .is_some_and(|m| m.eq_ignore_ascii_case("SPOT"))
            || inst.scheduling.preemptible.unwrap_or(false);
        let pricing_model = if is_spot {
            PricingModel::Spot
        } else {
            PricingModel::OnDemand
        };

        let spot_interruption = inst.preempted.unwrap_or(false).then(|| SpotInterruption {
            action: "preempt".to_owned(),
            termination_time: None,
        });

        let private_ip = inst
            .network_interfaces
            .into_iter()
            .find_map(|nic| nic.ip)
            .filter(|ip| !ip.is_empty());

        let disks = inst
            .disks
            .into_iter()
            .map(|d| {
                let kind = if d.disk_type.eq_ignore_ascii_case("LOCAL-SSD")
                    || d.disk_type.eq_ignore_ascii_case("SCRATCH")
                {
                    DiskKind::LocalSsd
                } else if d.disk_type.eq_ignore_ascii_case("PERSISTENT") {
                    DiskKind::NetworkBlock
                } else {
                    DiskKind::Unknown
                };
                DiskSpec {
                    name: d.device_name,
                    kind,
                    size_bytes: None,
                }
            })
            .collect();

        Ok(HostSpec {
            vendor: CloudVendor::Gcp,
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
        let val = self
            .client
            .get_optional_text("/computeMetadata/v1/instance/preempted", FLAVOR_HEADERS)
            .await?;
        Ok(val
            .as_deref()
            .is_some_and(|p| p.eq_ignore_ascii_case("TRUE"))
            .then(|| SpotInterruption {
                action: "preempt".to_owned(),
                termination_time: None,
            }))
    }
}
