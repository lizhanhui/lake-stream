use broker_core::config::BrokerConfig;
use common::config::load_config_from_file;
use protocol_kafka::KafkaServer;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() {
    let config = match parse_config_path() {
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

    let server = KafkaServer::start(config).await.unwrap_or_else(|e| {
        log::error!("failed to start lake-broker: {e:?}");
        std::process::exit(1);
    });

    shutdown_signal().await;

    log::info!("shutting down lake-broker...");
    server.stop().await;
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

fn parse_config_path() -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        if args[i] == "--config" || args[i] == "-c" {
            if i + 1 < args.len() {
                return Some(args[i + 1].clone());
            } else {
                eprintln!("--config requires a file path argument");
                std::process::exit(1);
            }
        }
        i += 1;
    }
    None
}
