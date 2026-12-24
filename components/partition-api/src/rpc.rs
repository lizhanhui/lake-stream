//! Internal PS request/reply protocol. An operation ID survives retries; the
//! exchange ID correlates each reply to one transport attempt.
use crate::{
    Assignment, DeadlineSnafu, Key, LocalCursor, Mutation, Page, PageLimit, Query, Record, Result,
    UnavailableSnafu, invalid,
};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::Sha256;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use uuid::Uuid;

pub const REQUEST_LIMIT: usize = 6 * 1024 * 1024;
pub const RESPONSE_LIMIT: usize = 20 * 1024 * 1024;
pub const MAX_TIMEOUT_MS: u64 = 30_000;

pub fn now_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| DeadlineSnafu.build())?
        .as_millis() as u64)
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum Operation {
    Get(Key),
    MultiGet {
        keys: Vec<Key>,
        read_time: u64,
    },
    Write {
        id: Uuid,
        ops: Vec<Mutation>,
    },
    Scan {
        query: Query,
        limit: PageLimit,
        cursor: Option<LocalCursor>,
        read_time: u64,
    },
}
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Request {
    pub exchange: Uuid,
    pub assignment: Assignment,
    pub deadline_ms: u64,
    pub op: Operation,
}
#[derive(Serialize, Deserialize, Debug)]
pub enum Response {
    Record(Option<Record>),
    Records(Vec<Option<Record>>),
    Revision(u64),
    Page(Box<Page>),
}
#[derive(Serialize, Deserialize, Debug)]
pub struct Reply {
    pub exchange: Uuid,
    pub result: Result<Response>,
}

#[async_trait::async_trait]
pub trait Dispatch: Send + Sync {
    async fn dispatch(&self, req: Request) -> Result<Response>;
}

/// A shared cluster key authenticates both directions. Use private networking
/// for confidentiality. Never serialize or log the key.
#[derive(Clone)]
pub struct Auth(Arc<[u8]>);
impl Auth {
    pub fn new(key: impl AsRef<[u8]>) -> Result<Self> {
        if key.as_ref().len() < 32 {
            return Err(invalid("PS RPC key must be at least 32 bytes"));
        }
        Ok(Self(Arc::from(key.as_ref())))
    }
    fn mac(&self, body: &[u8], request: bool) -> Hmac<Sha256> {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&self.0).expect("HMAC accepts arbitrary key length");
        mac.update(if request {
            b"lake-ps-request-v1"
        } else {
            b"lake-ps-reply-v1"
        });
        mac.update(body);
        mac
    }
    pub async fn send<T: Serialize>(
        &self,
        io: &mut TcpStream,
        msg: &T,
        request: bool,
    ) -> Result<()> {
        let limit = if request {
            REQUEST_LIMIT
        } else {
            RESPONSE_LIMIT
        };
        let mut body = Vec::new();
        let mut writer = LimitedWriter {
            body: &mut body,
            limit,
        };
        serde_json::to_writer(&mut writer, msg)
            .map_err(|_| invalid("invalid or oversized PS message"))?;
        let tag = self.mac(&body, request).finalize().into_bytes();
        io.write_u32(body.len() as u32)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        io.write_all(&tag)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        io.write_all(&body)
            .await
            .map_err(|_| UnavailableSnafu.build())
    }
    pub async fn receive<T: DeserializeOwned>(
        &self,
        io: &mut TcpStream,
        request: bool,
    ) -> Result<T> {
        let len = io.read_u32().await.map_err(|_| UnavailableSnafu.build())? as usize;
        if len == 0
            || len
                > if request {
                    REQUEST_LIMIT
                } else {
                    RESPONSE_LIMIT
                }
        {
            return Err(invalid("invalid PS frame length"));
        }
        let mut tag = [0; 32];
        io.read_exact(&mut tag)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        let mut body = vec![0; len];
        io.read_exact(&mut body)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        self.mac(&body, request)
            .verify_slice(&tag)
            .map_err(|_| UnavailableSnafu.build())?;
        serde_json::from_slice(&body).map_err(|_| invalid("invalid PS message"))
    }
}

struct LimitedWriter<'a> {
    body: &'a mut Vec<u8>,
    limit: usize,
}

impl std::io::Write for LimitedWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.body.len()) {
            return Err(std::io::Error::other("PS frame too large"));
        }
        self.body.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn frame_writer_rejects_overflow_before_appending() {
        let mut body = Vec::new();
        let mut writer = LimitedWriter {
            body: &mut body,
            limit: 4,
        };
        writer.write_all(b"1234").unwrap();
        assert!(writer.write_all(b"5").is_err());
        assert_eq!(body, b"1234");
    }

    #[tokio::test]
    async fn request_cannot_be_accepted_as_reply() {
        let auth = Auth::new(Uuid::new_v4().simple().to_string()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut sender = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut receiver, _) = listener.accept().await.unwrap();
        auth.send(&mut sender, &123u32, true).await.unwrap();
        assert!(matches!(
            auth.receive::<u32>(&mut receiver, false).await,
            Err(crate::Error::Unavailable { .. })
        ));
    }
}
