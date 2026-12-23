use partition_manager::{Config, Manager, Result, serve};
use serde::Deserialize;
use std::{net::SocketAddr, sync::Arc};
use tokio::net::TcpListener;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    listen: SocketAddr,
    metadata: Config,
}

#[tokio::main]
async fn main() -> Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("usage: partition-manager <config.toml>")?;
    let settings: Settings = toml::from_str(&std::fs::read_to_string(path)?)?;
    let socket = TcpListener::bind(settings.listen).await?;
    let pm = Arc::new(Manager::start(settings.metadata).await?);
    eprintln!("PM internal control endpoint: {}", socket.local_addr()?);
    let done = tokio::select! {
        r=serve(socket,pm.clone())=>r,
        r=tokio::signal::ctrl_c()=>r.map_err(Into::into),
    };
    pm.stop().await?;
    done
}
