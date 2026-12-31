use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use clap::Parser;
use common::config::load_config_from_file;
use protocol_kafka::KafkaServer;
use protocol_mqtt::MqttServer;
use tokio::net::TcpListener;

mod sqs;

#[derive(Parser)]
struct Args {
    #[arg(short, long)]
    config: Option<String>,
    /// Run only the SQS endpoint and its storage client.
    #[arg(long, requires = "config", conflicts_with = "partition_host_only")]
    sqs_only: bool,
    /// Host partition ranges without starting application protocols.
    #[arg(long, requires = "config")]
    partition_host_only: bool,
}

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() {
    let args = Args::parse();
    if args.sqs_only || args.partition_host_only {
        let role = if args.sqs_only {
            sqs::Role::Sqs
        } else {
            sqs::Role::Host
        };
        let path = args.config.as_deref().expect("clap requires --config");
        lake_stream::telemetry::init_telemetry("lake-broker", "info", "");
        let result = sqs::run(role, path).await;
        lake_stream::telemetry::shutdown_telemetry();
        if let Err(error) = result {
            eprintln!("lake-broker: {error}");
            std::process::exit(1);
        }
        return;
    }

    let config = match args.config {
        Some(path) => load_config_from_file::<BrokerConfig>(&path).unwrap_or_else(|e| {
            eprintln!("{e}");
            std::process::exit(1);
        }),
        None => BrokerConfig::default(),
    };

    lake_stream::telemetry::init_telemetry(
        "lake-broker",
        "info",
        config.otlp_endpoint.as_deref().unwrap_or(""),
    );

    log::info!("lake-broker starting with config: {:?}", config);

    let kafka_listener = if config.kafka_port > 0 {
        let l = TcpListener::bind(&config.kafka_bind_addr())
            .await
            .unwrap_or_else(|e| {
                log::error!("failed to bind Kafka TCP listener: {e}");
                std::process::exit(1);
            });
        Some(l)
    } else {
        None
    };

    let mqtt_listener = if config.mqtt_port > 0 {
        let l = TcpListener::bind(&config.mqtt_bind_addr())
            .await
            .unwrap_or_else(|e| {
                log::error!("failed to bind MQTT TCP listener: {e}");
                std::process::exit(1);
            });
        Some(l)
    } else {
        None
    };

    let mqtt_extra_listeners = if mqtt_listener.is_some() {
        protocol_mqtt::server::bind_configured_extra_listeners(&config)
            .await
            .unwrap_or_else(|e| {
                log::error!("failed to bind MQTT TLS/WS/WSS listener: {e:?}");
                std::process::exit(1);
            })
    } else {
        protocol_mqtt::server::MqttExtraListeners::default()
    };

    let bound_ports = BoundBrokerPorts {
        kafka_port: kafka_listener
            .as_ref()
            .and_then(|l| l.local_addr().ok())
            .map(|a| a.port())
            .unwrap_or(0),
        mqtt_port: mqtt_listener
            .as_ref()
            .and_then(|l| l.local_addr().ok())
            .map(|a| a.port())
            .unwrap_or(0),
        mesh_port: 0,
    };

    let ctx = BrokerContext::start(config, bound_ports)
        .await
        .unwrap_or_else(|e| {
            log::error!("failed to start BrokerContext: {e:?}");
            std::process::exit(1);
        });

    let kafka_server = kafka_listener.map(|l| {
        KafkaServer::start_with_context(l, ctx.clone()).unwrap_or_else(|e| {
            log::error!("failed to start KafkaServer: {e:?}");
            std::process::exit(1);
        })
    });

    let mqtt_server = match mqtt_listener {
        Some(l) => Some(
            MqttServer::start_with_listeners(l, mqtt_extra_listeners, ctx.clone())
                .await
                .unwrap_or_else(|e| {
                    log::error!("failed to start MqttServer: {e:?}");
                    std::process::exit(1);
                }),
        ),
        None => None,
    };

    shutdown_signal().await;

    log::info!("shutting down lake-broker...");
    if let Some(m) = mqtt_server {
        m.stop().await;
    }
    if let Some(k) = kafka_server {
        k.stop().await;
    }
    ctx.stop().await;
    lake_stream::telemetry::shutdown_telemetry();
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
