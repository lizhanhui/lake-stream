//! Lightweight async Kafka wire Admin client for `lsctl binding` and programmatic broker
//! administration (`DescribeConfigs` + `IncrementalAlterConfigs`).

use std::time::Duration;

use broker_core::routing::{MqttPartitionStrategy, parse_mqtt_bindings_csv};
use bytes::{BufMut, BytesMut};
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource, AlterableConfig,
};
use kafka_protocol::messages::{
    ApiKey, DescribeConfigsRequest, DescribeConfigsResponse, IncrementalAlterConfigsRequest,
    IncrementalAlterConfigsResponse, RequestHeader, ResponseHeader,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::handlers::admin::{
    CONFIG_MQTT_BINDINGS, CONFIG_MQTT_DEFAULT_BINDING, CONFIG_MQTT_PARTITION_KEY,
};

const RESOURCE_TYPE_TOPIC: i8 = 2;
const OP_SET: i8 = 0;
const OP_DELETE: i8 = 1;
const OP_APPEND: i8 = 2;
const OP_SUBTRACT: i8 = 3;

/// Summary of a Kafka topic's MQTT exchange bindings and partition strategy.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TopicBindingsView {
    pub topic: String,
    pub default_binding: String,
    pub exchange_bindings: Vec<String>,
    pub partition_key: String,
}

impl TopicBindingsView {
    /// Render a human-readable table representation for CLI tools (`lsctl binding`).
    pub fn format_table(&self) -> String {
        use std::fmt::Write as _;
        let mut out = String::new();
        let _ = writeln!(out, "Topic:             {}", self.topic);
        let _ = writeln!(out, "Default Binding:   {} (1:1)", self.default_binding);
        let _ = writeln!(out, "Partition Key:     {}", self.partition_key);
        if self.exchange_bindings.is_empty() {
            let _ = writeln!(out, "Exchange Bindings: (none)");
        } else {
            let _ = writeln!(out, "Exchange Bindings:");
            for f in &self.exchange_bindings {
                let _ = writeln!(out, "  - {f}");
            }
        }
        out
    }
}

/// Minimal Kafka TCP admin client with comma-separated multi-broker failover.
pub struct KafkaAdminClient {
    stream: TcpStream,
    timeout: Duration,
    corr_id: i32,
}

impl KafkaAdminClient {
    /// Connect to the first reachable `lake-broker` Kafka TCP address in `broker_addrs`.
    pub async fn connect_any(broker_addrs: &[String], timeout: Duration) -> Result<Self, String> {
        if broker_addrs.is_empty() {
            return Err("no broker addresses provided".to_string());
        }
        let connect_timeout = timeout.min(Duration::from_secs(5));
        let mut last_err = None;
        for addr in broker_addrs {
            match tokio::time::timeout(connect_timeout, TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => {
                    let _ = stream.set_nodelay(true);
                    return Ok(Self {
                        stream,
                        timeout,
                        corr_id: 1,
                    });
                }
                Ok(Err(e)) => last_err = Some(format!("{addr}: {e}")),
                Err(_) => last_err = Some(format!("{addr}: connect timed out")),
            }
        }
        Err(format!(
            "failed to connect to lake-broker ({}): {}",
            broker_addrs.join(", "),
            last_err.unwrap_or_else(|| "unknown error".to_string())
        ))
    }

    async fn call<Req: Encodable, Resp: Decodable>(
        &mut self,
        api_key: ApiKey,
        api_version: i16,
        req: &Req,
    ) -> Result<Resp, String> {
        let corr = self.corr_id;
        self.corr_id = self.corr_id.wrapping_add(1).max(1);

        let req_hdr_ver = api_key.request_header_version(api_version);
        let resp_hdr_ver = api_key.response_header_version(api_version);

        let hdr = RequestHeader::default()
            .with_request_api_key(api_key as i16)
            .with_request_api_version(api_version)
            .with_correlation_id(corr)
            .with_client_id(Some(StrBytes::from_static_str("lsctl")));

        let mut buf = BytesMut::with_capacity(128);
        buf.put_u32(0);
        hdr.encode(&mut buf, req_hdr_ver)
            .map_err(|e| format!("encode kafka request header: {e}"))?;
        req.encode(&mut buf, api_version)
            .map_err(|e| format!("encode kafka request body: {e}"))?;
        let frame_len = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&frame_len.to_be_bytes());

        tokio::time::timeout(self.timeout, async {
            self.stream
                .write_all(&buf)
                .await
                .map_err(|e| format!("write kafka request: {e}"))?;
            self.stream
                .flush()
                .await
                .map_err(|e| format!("flush kafka request: {e}"))?;

            let mut len_buf = [0u8; 4];
            self.stream
                .read_exact(&mut len_buf)
                .await
                .map_err(|e| format!("read kafka response length: {e}"))?;
            let resp_len = u32::from_be_bytes(len_buf) as usize;
            let mut resp_bytes = BytesMut::zeroed(resp_len);
            self.stream
                .read_exact(&mut resp_bytes)
                .await
                .map_err(|e| format!("read kafka response body: {e}"))?;
            let mut resp_buf = resp_bytes.freeze();

            let resp_hdr = ResponseHeader::decode(&mut resp_buf, resp_hdr_ver)
                .map_err(|e| format!("decode kafka response header: {e}"))?;
            if resp_hdr.correlation_id != corr {
                return Err(format!(
                    "correlation_id mismatch: expected {corr}, got {}",
                    resp_hdr.correlation_id
                ));
            }
            Resp::decode(&mut resp_buf, api_version)
                .map_err(|e| format!("decode kafka response body: {e}"))
        })
        .await
        .map_err(|_| format!("kafka admin RPC timed out after {:?}", self.timeout))?
    }

    /// Fetch the default 1:1 binding, exchange bindings, and `mqtt.partition.key` for `topic`.
    pub async fn describe_topic_bindings(
        &mut self,
        topic: &str,
    ) -> Result<TopicBindingsView, String> {
        let req = DescribeConfigsRequest::default().with_resources(vec![
            DescribeConfigsResource::default()
                .with_resource_type(RESOURCE_TYPE_TOPIC)
                .with_resource_name(StrBytes::from_string(topic.to_string()))
                .with_configuration_keys(Some(vec![
                    StrBytes::from_static_str(CONFIG_MQTT_DEFAULT_BINDING),
                    StrBytes::from_static_str(CONFIG_MQTT_BINDINGS),
                    StrBytes::from_static_str(CONFIG_MQTT_PARTITION_KEY),
                ])),
        ]);
        let resp: DescribeConfigsResponse = self.call(ApiKey::DescribeConfigs, 4, &req).await?;
        let res = resp
            .results
            .into_iter()
            .next()
            .ok_or_else(|| "empty DescribeConfigsResponse".to_string())?;
        if res.error_code != 0 {
            return Err(format!(
                "DescribeConfigs failed for '{topic}' (code={}): {}",
                res.error_code,
                res.error_message
                    .as_deref()
                    .unwrap_or("unknown broker error")
            ));
        }

        let mut default_binding = String::new();
        let mut exchange_bindings = Vec::new();
        let mut partition_key = "topic".to_string();
        for cfg in res.configs {
            let val = cfg.value.as_deref().unwrap_or("");
            match cfg.name.as_str() {
                CONFIG_MQTT_DEFAULT_BINDING => default_binding = val.to_string(),
                CONFIG_MQTT_BINDINGS => {
                    exchange_bindings = parse_mqtt_bindings_csv(val).unwrap_or_default();
                }
                CONFIG_MQTT_PARTITION_KEY => partition_key = val.to_string(),
                _ => {}
            }
        }
        Ok(TopicBindingsView {
            topic: topic.to_string(),
            default_binding,
            exchange_bindings,
            partition_key,
        })
    }

    /// Append one or more MQTT filters (`OP_APPEND`) and optionally update `mqtt.partition.key`.
    pub async fn append_topic_bindings(
        &mut self,
        topic: &str,
        filters: &[String],
        partition_key: Option<MqttPartitionStrategy>,
    ) -> Result<(), String> {
        let mut configs = Vec::new();
        if !filters.is_empty() {
            configs.push(
                AlterableConfig::default()
                    .with_name(StrBytes::from_static_str(CONFIG_MQTT_BINDINGS))
                    .with_config_operation(OP_APPEND)
                    .with_value(Some(StrBytes::from_string(filters.join(",")))),
            );
        }
        if let Some(pk) = partition_key {
            configs.push(
                AlterableConfig::default()
                    .with_name(StrBytes::from_static_str(CONFIG_MQTT_PARTITION_KEY))
                    .with_config_operation(OP_SET)
                    .with_value(Some(StrBytes::from_static_str(pk.as_config_str()))),
            );
        }
        self.send_incremental_alter(topic, configs).await
    }

    /// Remove one or more MQTT filters (`OP_SUBTRACT`) from `topic`.
    pub async fn remove_topic_bindings(
        &mut self,
        topic: &str,
        filters: &[String],
    ) -> Result<(), String> {
        let configs = vec![
            AlterableConfig::default()
                .with_name(StrBytes::from_static_str(CONFIG_MQTT_BINDINGS))
                .with_config_operation(OP_SUBTRACT)
                .with_value(Some(StrBytes::from_string(filters.join(",")))),
        ];
        self.send_incremental_alter(topic, configs).await
    }

    /// Atomically replace or clear (`clear = true` -> `OP_DELETE`) exchange bindings on `topic`.
    pub async fn set_topic_bindings(
        &mut self,
        topic: &str,
        filters: &[String],
        clear: bool,
        partition_key: Option<MqttPartitionStrategy>,
    ) -> Result<(), String> {
        let mut configs = Vec::new();
        if clear {
            configs.push(
                AlterableConfig::default()
                    .with_name(StrBytes::from_static_str(CONFIG_MQTT_BINDINGS))
                    .with_config_operation(OP_DELETE)
                    .with_value(None),
            );
        } else if !filters.is_empty() {
            configs.push(
                AlterableConfig::default()
                    .with_name(StrBytes::from_static_str(CONFIG_MQTT_BINDINGS))
                    .with_config_operation(OP_SET)
                    .with_value(Some(StrBytes::from_string(filters.join(",")))),
            );
        }
        if let Some(pk) = partition_key {
            configs.push(
                AlterableConfig::default()
                    .with_name(StrBytes::from_static_str(CONFIG_MQTT_PARTITION_KEY))
                    .with_config_operation(OP_SET)
                    .with_value(Some(StrBytes::from_static_str(pk.as_config_str()))),
            );
        }
        if configs.is_empty() {
            return Err("nothing to update: supply filter(s), --clear, or --partition-key".into());
        }
        self.send_incremental_alter(topic, configs).await
    }

    async fn send_incremental_alter(
        &mut self,
        topic: &str,
        configs: Vec<AlterableConfig>,
    ) -> Result<(), String> {
        let req = IncrementalAlterConfigsRequest::default()
            .with_validate_only(false)
            .with_resources(vec![
                AlterConfigsResource::default()
                    .with_resource_type(RESOURCE_TYPE_TOPIC)
                    .with_resource_name(StrBytes::from_string(topic.to_string()))
                    .with_configs(configs),
            ]);
        let resp: IncrementalAlterConfigsResponse =
            self.call(ApiKey::IncrementalAlterConfigs, 1, &req).await?;
        let res = resp
            .responses
            .into_iter()
            .next()
            .ok_or_else(|| "empty IncrementalAlterConfigsResponse".to_string())?;
        if res.error_code != 0 {
            return Err(format!(
                "IncrementalAlterConfigs failed for '{topic}' (code={}): {}",
                res.error_code,
                res.error_message
                    .as_deref()
                    .unwrap_or("unknown broker error")
            ));
        }
        Ok(())
    }
}
