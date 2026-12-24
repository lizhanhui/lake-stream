//! Length-prefixed binary (FlatBuffers) and JSON (OpenRaft internal) TCP framing.
use crate::{InvalidFrameSnafu, Result};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

pub async fn receive_bytes(io: &mut TcpStream, max: usize) -> Result<Vec<u8>> {
    let n = io.read_u32().await? as usize;
    if n == 0 || n > max {
        return InvalidFrameSnafu {
            message: format!("invalid PM frame length {n} (max {max})"),
        }
        .fail();
    }
    let mut data = vec![0; n];
    io.read_exact(&mut data).await?;
    Ok(data)
}

pub async fn send_bytes(io: &mut TcpStream, data: &[u8], max: usize) -> Result<()> {
    if data.is_empty() || data.len() > max {
        return InvalidFrameSnafu {
            message: format!("PM frame invalid or too large: {} (max {max})", data.len()),
        }
        .fail();
    }
    io.write_u32(data.len() as u32).await?;
    io.write_all(data).await?;
    Ok(())
}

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
        return InvalidFrameSnafu {
            message: format!("invalid PM frame length {n} (max {max})"),
        }
        .fail();
    }
    let mut data = vec![0; n];
    io.read_exact(&mut data).await?;
    Ok(serde_json::from_slice(&data)?)
}

pub async fn send<T: Serialize>(io: &mut TcpStream, value: &T, max: usize) -> Result<()> {
    let data = serde_json::to_vec(value)?;
    send_bytes(io, &data, max).await
}
