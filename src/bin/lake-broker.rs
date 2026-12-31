use std::fs;
use std::io;

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::errors::BrokerError;
use clap::Parser;
use lake_stream::telemetry;
use protocol_kafka::KafkaServer;
use protocol_mqtt::MqttServer;
use protocol_mqtt::server::{MqttExtraListeners, bind_configured_extra_listeners};
use protocol_sqs::SqsServer;
use tokio::net::TcpListener;

#[derive(Parser)]
struct Args {
    #[arg(short, long)]
    config: Option<String>,
}

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn parse_config(text: &str) -> io::Result<BrokerConfig> {
    // TOML errors may echo raw lines containing credentials.
    let config: BrokerConfig = toml::from_str(text)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid broker TOML"))?;
    config.validate_sqs()?;
    Ok(config)
}

#[tokio::main]
async fn main() -> Result<(), BrokerError> {
    let config = match Args::parse().config {
        Some(path) => parse_config(&fs::read_to_string(path)?)?,
        None => BrokerConfig::default(),
    };
    telemetry::init_telemetry(
        "lake-broker",
        "info",
        config.otlp_endpoint.as_deref().unwrap_or(""),
    );
    let result = run(config).await;
    telemetry::shutdown_telemetry();
    result
}

async fn run(config: BrokerConfig) -> Result<(), BrokerError> {
    log::info!("lake-broker starting with config: {:?}", config);
    let kafka = if config.kafka_port > 0 {
        Some(TcpListener::bind(config.kafka_bind_addr()).await?)
    } else {
        None
    };
    let mqtt = if config.mqtt_port > 0 {
        Some(TcpListener::bind(config.mqtt_bind_addr()).await?)
    } else {
        None
    };
    let extra = if mqtt.is_some() {
        bind_configured_extra_listeners(&config).await?
    } else {
        MqttExtraListeners::default()
    };
    let sqs = match &config.sqs {
        Some(sqs) => Some(TcpListener::bind(sqs.listen).await?),
        None => None,
    };
    let ports = BoundBrokerPorts {
        kafka_port: config.kafka_port,
        mqtt_port: config.mqtt_port,
        mesh_port: 0,
    };
    let ctx = BrokerContext::start(config, ports).await?;
    let mut kafka_server = None;
    let mut mqtt_server = None;
    let mut sqs_server = None;
    // Use the same teardown path on partial startup and normal shutdown.
    let result = async {
        if let Some(listener) = sqs {
            sqs_server = Some(SqsServer::start_with_context(listener, ctx.clone()).await?);
        }
        if let Some(listener) = mqtt {
            mqtt_server =
                Some(MqttServer::start_with_listeners(listener, extra, ctx.clone()).await?);
        }
        if let Some(listener) = kafka {
            kafka_server = Some(KafkaServer::start_with_context(listener, ctx.clone())?);
        }
        shutdown_signal().await;
        Ok(())
    }
    .await;
    log::info!("shutting down lake-broker...");
    tokio::join!(
        async {
            if let Some(server) = sqs_server {
                server.stop().await;
            }
        },
        async {
            if let Some(server) = mqtt_server {
                server.stop().await;
            }
        },
        async {
            if let Some(server) = kafka_server {
                server.stop().await;
            }
        },
    );
    ctx.stop().await;
    result
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to listen for ctrl_c");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => { log::info!("received SIGINT, initiating graceful shutdown"); }
        _ = terminate => { log::info!("received SIGTERM, initiating graceful shutdown"); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_normal_broker_cli_is_supported() {
        Args::try_parse_from(["lake-broker", "--config", "broker.toml"]).unwrap();
        for role in ["--sqs-only", "--partition-host-only"] {
            assert!(
                Args::try_parse_from(["lake-broker", role, "--config", "broker.toml"]).is_err()
            );
        }
    }

    #[test]
    fn invalid_sqs_configuration_does_not_echo_secrets() {
        let err = parse_config("[sqs]\nsecret = 'private-value'").unwrap_err();
        assert_eq!(err.to_string(), "invalid broker TOML");
    }
}
