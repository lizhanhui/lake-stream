//! Internal PS request/reply protocol (FlatBuffers + HMAC-SHA256).
//!
//! An operation ID survives retries; the exchange ID correlates each reply to one
//! transport attempt.
use crate::fb_codec::ps;
use crate::{
    Assignment, DeadlineSnafu, Key, LocalCursor, Mutation, Page, PageLimit, Query, Record, Result,
    UnavailableSnafu, invalid,
};
use hmac::{Hmac, KeyInit, Mac};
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

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
pub struct Request {
    pub exchange: Uuid,
    pub assignment: Assignment,
    pub deadline_ms: u64,
    pub op: Operation,
}

#[derive(Debug)]
pub enum Response {
    Record(Option<Record>),
    Records(Vec<Option<Record>>),
    Revision(u64),
    Page(Box<Page>),
}

#[derive(Debug)]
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

    pub async fn send_raw(&self, io: &mut TcpStream, body: &[u8], request: bool) -> Result<()> {
        let limit = if request {
            REQUEST_LIMIT
        } else {
            RESPONSE_LIMIT
        };
        if body.is_empty() || body.len() > limit {
            return Err(invalid("invalid or oversized PS message"));
        }
        let tag = self.mac(body, request).finalize().into_bytes();
        let mut header = [0u8; 36];
        header[..4].copy_from_slice(&(body.len() as u32).to_be_bytes());
        header[4..36].copy_from_slice(&tag);
        io.write_all(&header)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        io.write_all(body)
            .await
            .map_err(|_| UnavailableSnafu.build())
    }

    pub async fn receive_raw(&self, io: &mut TcpStream, request: bool) -> Result<Vec<u8>> {
        let len = io.read_u32().await.map_err(|_| UnavailableSnafu.build())? as usize;
        let limit = if request {
            REQUEST_LIMIT
        } else {
            RESPONSE_LIMIT
        };
        if len == 0 || len > limit {
            return Err(invalid("invalid PS frame length"));
        }
        let mut tag = [0u8; 32];
        io.read_exact(&mut tag)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        let mut body = vec![0u8; len];
        io.read_exact(&mut body)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        self.mac(&body, request)
            .verify_slice(&tag)
            .map_err(|_| UnavailableSnafu.build())?;
        Ok(body)
    }

    pub async fn send_request(&self, io: &mut TcpStream, req: &Request) -> Result<()> {
        let body = ps::encode_request(req);
        self.send_raw(io, &body, true).await
    }

    pub async fn receive_request(&self, io: &mut TcpStream) -> Result<Request> {
        let body = self.receive_raw(io, true).await?;
        ps::decode_request(&body)
    }

    pub async fn send_reply(&self, io: &mut TcpStream, reply: &Reply) -> Result<()> {
        let body = ps::encode_reply(reply);
        self.send_raw(io, &body, false).await
    }

    pub async fn receive_reply(&self, io: &mut TcpStream) -> Result<Reply> {
        let body = self.receive_raw(io, false).await?;
        ps::decode_reply(&body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Condition, PartitionId, PartitionKey, RangePartition, TableId};
    use bytes::Bytes;

    #[tokio::test]
    async fn request_cannot_be_accepted_as_reply() {
        let auth = Auth::new(Uuid::new_v4().simple().to_string()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut sender = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut receiver, _) = listener.accept().await.unwrap();
        auth.send_raw(&mut sender, b"hello", true).await.unwrap();
        assert!(matches!(
            auth.receive_raw(&mut receiver, false).await,
            Err(crate::Error::Unavailable { .. })
        ));
    }

    #[tokio::test]
    async fn flatbuffers_ps_request_and_reply_round_trip() {
        let auth = Auth::new(Uuid::new_v4().simple().to_string()).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut server, _) = listener.accept().await.unwrap();

        let key = Key::new(TableId(3), 7, &b"bin\0key\xff"[..], &b"row\0val"[..]);
        let req = Request {
            exchange: Uuid::new_v4(),
            assignment: Assignment {
                range: RangePartition {
                    id: PartitionId(9),
                    table: TableId(3),
                    lower: Some(PartitionKey::new(7, &b"a\0"[..])),
                    upper: None,
                },
                generation: Uuid::new_v4(),
                server_id: 2,
                incarnation: Uuid::new_v4(),
                epoch: 4,
            },
            deadline_ms: 123_456,
            op: Operation::Write {
                id: Uuid::new_v4(),
                ops: vec![Mutation {
                    key: key.clone(),
                    condition: Condition::Revision(5),
                    value: Some(Bytes::from_static(&[0, 1, 2, 255, 254])),
                    expires_at_ms: Some(999_999),
                }],
            },
        };

        auth.send_request(&mut client, &req).await.unwrap();
        let decoded_req = auth.receive_request(&mut server).await.unwrap();
        assert_eq!(decoded_req.exchange, req.exchange);
        assert_eq!(decoded_req.assignment, req.assignment);
        assert_eq!(decoded_req.deadline_ms, req.deadline_ms);
        let Operation::Write { ops, .. } = decoded_req.op else {
            panic!("expected Write");
        };
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].key, key);
        assert_eq!(ops[0].value.as_deref(), Some(&[0u8, 1, 2, 255, 254][..]));
        assert_eq!(ops[0].expires_at_ms, Some(999_999));

        let reply = Reply {
            exchange: req.exchange,
            result: Ok(Response::Revision(6)),
        };
        auth.send_reply(&mut server, &reply).await.unwrap();
        let decoded_reply = auth.receive_reply(&mut client).await.unwrap();
        assert_eq!(decoded_reply.exchange, req.exchange);
        assert!(matches!(decoded_reply.result, Ok(Response::Revision(6))));
    }
}
