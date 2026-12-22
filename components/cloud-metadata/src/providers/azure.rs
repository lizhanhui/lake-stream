//! Microsoft Azure Instance Metadata Service (IMDS).
//!
//! Reference: <https://learn.microsoft.com/en-us/azure/virtual-machines/instance-metadata-service>

use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;

use crate::http::ImdsHttpClient;
use crate::{
    CloudMetadataProvider, CloudVendor, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, DiskKind,
    DiskSpec, HostSpec, HttpSnafu, MetadataError, ParseSnafu, PricingModel, SpotInterruption,
};

pub const DEFAULT_AZURE_ENDPOINT: &str = "http://169.254.169.254";
const AZURE_HEADERS: &[(&str, &str)] = &[("Metadata", "true")];
const INSTANCE_PATH: &str = "/metadata/instance?api-version=2021-02-01";
const SCHEDULED_EVENTS_PATH: &str = "/metadata/scheduledevents?api-version=2020-07-01";

/// Microsoft Azure VM IMDS provider.
#[derive(Clone, Debug)]
pub struct AzureProvider {
    client: ImdsHttpClient,
}

impl Default for AzureProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl AzureProvider {
    pub fn new() -> Self {
        Self::with_endpoint(
            DEFAULT_AZURE_ENDPOINT,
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
struct AzureInstance {
    compute: AzureCompute,
    #[serde(default)]
    network: AzureNetwork,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AzureCompute {
    #[serde(default)]
    vm_id: String,
    #[serde(default)]
    vm_size: String,
    #[serde(default)]
    location: String,
    #[serde(default)]
    zone: String,
    #[serde(default)]
    placement_group_id: String,
    #[serde(default)]
    priority: String,
    #[serde(default)]
    storage_profile: AzureStorageProfile,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AzureStorageProfile {
    #[serde(default)]
    data_disks: Vec<AzureDataDisk>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AzureDataDisk {
    #[serde(default)]
    name: String,
    /// Azure IMDS returns `diskSizeGB` as a JSON number in newer API versions
    /// and as a numeric string in older versions.
    #[serde(
        default,
        rename = "diskSizeGB",
        deserialize_with = "deserialize_opt_u64"
    )]
    disk_size_gb: Option<u64>,
}

fn deserialize_opt_u64<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    match val {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) => Ok(n.as_u64()),
        Some(serde_json::Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                trimmed
                    .parse::<u64>()
                    .map(Some)
                    .map_err(serde::de::Error::custom)
            }
        }
        Some(other) => Err(serde::de::Error::custom(format!(
            "expected number or numeric string for diskSizeGB, got {other}"
        ))),
    }
}

#[derive(Default, Deserialize)]
struct AzureNetwork {
    #[serde(default)]
    interface: Vec<AzureInterface>,
}

#[derive(Deserialize)]
struct AzureInterface {
    #[serde(default)]
    ipv4: AzureIpv4,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AzureIpv4 {
    #[serde(default)]
    ip_address: Vec<AzureIpAddress>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AzureIpAddress {
    #[serde(default)]
    private_ip_address: String,
}

#[derive(Deserialize)]
struct AzureScheduledEvents {
    #[serde(default, rename = "Events")]
    events: Vec<AzureEvent>,
}

#[derive(Deserialize)]
struct AzureEvent {
    #[serde(default, rename = "EventType")]
    event_type: String,
    #[serde(default, rename = "NotBefore")]
    not_before: Option<String>,
}

#[async_trait]
impl CloudMetadataProvider for AzureProvider {
    fn vendor(&self) -> CloudVendor {
        CloudVendor::Azure
    }

    async fn probe(&self) -> bool {
        match self.client.get(INSTANCE_PATH, AZURE_HEADERS).await {
            Ok(resp) if resp.status == 200 => {
                serde_json::from_slice::<AzureInstance>(&resp.body).is_ok()
            }
            _ => false,
        }
    }

    async fn detect(&self) -> Result<HostSpec, MetadataError> {
        let resp = self.client.get(INSTANCE_PATH, AZURE_HEADERS).await?;
        if resp.status != 200 {
            return HttpSnafu {
                message: format!("Azure IMDS returned HTTP {}", resp.status),
            }
            .fail();
        }
        let inst: AzureInstance = serde_json::from_slice(&resp.body).map_err(|e| {
            ParseSnafu {
                message: format!("parse Azure IMDS response: {e}"),
            }
            .build()
        })?;

        let region = inst.compute.location;
        let availability_zone = if inst.compute.zone.is_empty() {
            region.clone()
        } else {
            format!("{region}-{}", inst.compute.zone)
        };
        let placement_group = (!inst.compute.placement_group_id.is_empty())
            .then_some(inst.compute.placement_group_id);
        let pricing_model = match inst.compute.priority.to_ascii_lowercase().as_str() {
            "spot" | "low" => PricingModel::Spot,
            "regular" | "" => PricingModel::OnDemand,
            _ => PricingModel::Unknown,
        };
        let private_ip = inst
            .network
            .interface
            .into_iter()
            .flat_map(|iface| iface.ipv4.ip_address)
            .map(|ip| ip.private_ip_address)
            .find(|ip| !ip.is_empty());

        let disks = inst
            .compute
            .storage_profile
            .data_disks
            .into_iter()
            .map(|d| {
                let size_bytes = d
                    .disk_size_gb
                    .map(|gb| gb.saturating_mul(1024 * 1024 * 1024));
                DiskSpec {
                    name: d.name,
                    kind: DiskKind::NetworkBlock,
                    size_bytes,
                }
            })
            .collect();

        let spot_interruption = self.spot_interruption().await.ok().flatten();

        Ok(HostSpec {
            vendor: CloudVendor::Azure,
            instance_id: inst.compute.vm_id,
            instance_type: inst.compute.vm_size,
            region,
            availability_zone,
            placement_group,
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
        let resp = match self.client.get(SCHEDULED_EVENTS_PATH, AZURE_HEADERS).await {
            Ok(r) if r.status == 200 => r,
            _ => return Ok(None),
        };
        let Ok(events) = serde_json::from_slice::<AzureScheduledEvents>(&resp.body) else {
            return Ok(None);
        };
        Ok(events
            .events
            .into_iter()
            .find(|ev| ev.event_type.eq_ignore_ascii_case("Preempt"))
            .map(|ev| SpotInterruption {
                action: ev.event_type.to_ascii_lowercase(),
                termination_time: ev.not_before.filter(|s| !s.is_empty()),
            }))
    }
}
