//! One bounded JSON request and reply per internal TCP connection.
use crate::Result;
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

pub async fn receive<T: DeserializeOwned>(io: &mut TcpStream, max: usize) -> Result<T> {
    let n = io.read_u32().await? as usize;
    receive_body(io, n, max).await
}

pub async fn receive_body<T: DeserializeOwned>(
    io: &mut TcpStream,
    n: usize,
    max: usize,
) -> Result<T> {
    if n == 0 || n > max {
        return Err("invalid PM frame length".into());
    }
    let mut data = vec![0; n];
    io.read_exact(&mut data).await?;
    Ok(serde_json::from_slice(&data)?)
}
pub async fn send<T: Serialize>(io: &mut TcpStream, value: &T, max: usize) -> Result<()> {
    let data = serde_json::to_vec(value)?;
    if data.len() > max {
        return Err("PM frame too large".into());
    }
    io.write_u32(data.len() as u32).await?;
    io.write_all(&data).await?;
    Ok(())
}
