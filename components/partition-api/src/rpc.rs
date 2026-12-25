//! Internal PS request/reply protocol (FlatBuffers + HMAC-SHA256).
//!
//! An operation ID survives retries; the exchange ID correlates each reply to one
//! transport attempt.
use crate::fb_codec::ps;
use crate::{
    Assignment, DeadlineSnafu, Key, LocalCursor, Mutation, Page, PageLimit, Query, Record, Result,
    UnavailableSnafu, invalid,
};
use aws_lc_rs::hmac;
use bytes::Bytes;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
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
        cursor: Option<Box<LocalCursor>>,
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
pub struct Auth {
    key: Arc<hmac::Key>,
}

impl Auth {
    pub fn new(key: impl AsRef<[u8]>) -> Result<Self> {
        if key.as_ref().len() < 32 {
            return Err(invalid("PS RPC key must be at least 32 bytes"));
        }
        Ok(Self {
            key: Arc::new(hmac::Key::new(hmac::HMAC_SHA256, key.as_ref())),
        })
    }

    #[inline]
    fn sign(&self, body: &[u8], request: bool) -> hmac::Tag {
        let mut ctx = hmac::Context::with_key(&self.key);
        ctx.update(if request {
            b"lake-ps-request-v1"
        } else {
            b"lake-ps-reply-v1"
        });
        ctx.update(body);
        ctx.sign()
    }

    /// Zero-copy frame assembly: write `[len: u32 BE][hmac: 32B]` directly into the 36 bytes
    /// immediately preceding `head` in a collapsed FlatBuffers buffer whenever `head >= 36`.
    pub fn frame_collapsed(&self, mut buf: Vec<u8>, head: usize, request: bool) -> Result<Bytes> {
        let body = &buf[head..];
        let limit = if request {
            REQUEST_LIMIT
        } else {
            RESPONSE_LIMIT
        };
        if body.is_empty() || body.len() > limit {
            return Err(invalid("invalid or oversized PS message"));
        }
        let body_len = body.len() as u32;
        let tag = self.sign(body, request);
        if head >= 36 {
            let start = head - 36;
            buf[start..start + 4].copy_from_slice(&body_len.to_be_bytes());
            buf[start + 4..head].copy_from_slice(tag.as_ref());
            return Ok(Bytes::from(buf).slice(start..));
        }
        let mut frame = Vec::with_capacity(36 + body.len());
        frame.extend_from_slice(&body_len.to_be_bytes());
        frame.extend_from_slice(tag.as_ref());
        frame.extend_from_slice(body);
        Ok(Bytes::from(frame))
    }

    /// Frame `[len: u32 BE][hmac: 32B][body]` into a single contiguous buffer so multiplexed
    /// writers issue one syscall per frame (or coalesce multiple frames).
    pub fn frame_raw(&self, body: &[u8], request: bool) -> Result<Bytes> {
        let limit = if request {
            REQUEST_LIMIT
        } else {
            RESPONSE_LIMIT
        };
        if body.is_empty() || body.len() > limit {
            return Err(invalid("invalid or oversized PS message"));
        }
        let tag = self.sign(body, request);
        let mut frame = Vec::with_capacity(36 + body.len());
        frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
        frame.extend_from_slice(tag.as_ref());
        frame.extend_from_slice(body);
        Ok(Bytes::from(frame))
    }

    pub fn frame_request(&self, req: &Request) -> Result<Bytes> {
        let (buf, head) = ps::encode_request_collapsed(req);
        self.frame_collapsed(buf, head, true)
    }

    pub fn frame_reply(&self, reply: &Reply) -> Result<Bytes> {
        let (buf, head) = ps::encode_reply_collapsed(reply);
        self.frame_collapsed(buf, head, false)
    }

    pub async fn send_raw<W: AsyncWrite + Unpin>(
        &self,
        io: &mut W,
        body: &[u8],
        request: bool,
    ) -> Result<()> {
        let frame = self.frame_raw(body, request)?;
        io.write_all(&frame)
            .await
            .map_err(|_| UnavailableSnafu.build())
    }

    pub async fn receive_raw<R: AsyncRead + Unpin>(
        &self,
        io: &mut R,
        request: bool,
    ) -> Result<Bytes> {
        let mut header = [0u8; 36];
        io.read_exact(&mut header)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        let len = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
        let limit = if request {
            REQUEST_LIMIT
        } else {
            RESPONSE_LIMIT
        };
        if len == 0 || len > limit {
            return Err(invalid("invalid PS frame length"));
        }
        let mut body = vec![0u8; len];
        io.read_exact(&mut body)
            .await
            .map_err(|_| UnavailableSnafu.build())?;
        let expected = self.sign(&body, request);
        if !ct_eq_32(expected.as_ref(), &header[4..36]) {
            return UnavailableSnafu.fail();
        }
        Ok(Bytes::from(body))
    }

    pub async fn send_request<W: AsyncWrite + Unpin>(
        &self,
        io: &mut W,
        req: &Request,
    ) -> Result<()> {
        let frame = self.frame_request(req)?;
        io.write_all(&frame)
            .await
            .map_err(|_| UnavailableSnafu.build())
    }

    pub async fn receive_request<R: AsyncRead + Unpin>(&self, io: &mut R) -> Result<Request> {
        let body = self.receive_raw(io, true).await?;
        ps::decode_request_bytes(body)
    }

    pub async fn send_reply<W: AsyncWrite + Unpin>(&self, io: &mut W, reply: &Reply) -> Result<()> {
        let frame = self.frame_reply(reply)?;
        io.write_all(&frame)
            .await
            .map_err(|_| UnavailableSnafu.build())
    }

    pub async fn receive_reply<R: AsyncRead + Unpin>(&self, io: &mut R) -> Result<Reply> {
        let body = self.receive_raw(io, false).await?;
        ps::decode_reply_bytes(body)
    }
}

#[inline]
fn ct_eq_32(a: &[u8], b: &[u8]) -> bool {
    if a.len() != 32 || b.len() != 32 {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    std::hint::black_box(diff) == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Condition, PartitionId, PartitionKey, RangePartition, TableId};
    use bytes::Bytes;
    use tokio::net::TcpStream;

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
                ops: vec![
                    Mutation::check(key.clone(), Condition::Absent),
                    Mutation::put(key.clone(), Bytes::from_static(&[0, 1, 2, 255, 254]))
                        .when(Condition::Revision(5))
                        .expires_at(999_999),
                ],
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
        assert_eq!(ops.len(), 2);
        assert!(ops[0].is_check());
        assert_eq!(ops[0].condition, Condition::Absent);
        assert_eq!(ops[1].key, key);
        assert_eq!(
            ops[1].value().map(Bytes::as_ref),
            Some(&[0u8, 1, 2, 255, 254][..])
        );
        assert_eq!(ops[1].expires_at_ms, Some(999_999));

        let reply = Reply {
            exchange: req.exchange,
            result: Ok(Response::Revision(6)),
        };
        // Verify zero-copy prefix headroom (`head >= 36`) and bit-for-bit parity with `frame_raw`.
        let (req_buf, req_head) = ps::encode_request_collapsed(&req);
        assert!(
            req_head >= 36,
            "expected >=36B leading headroom, got {req_head}"
        );
        assert_eq!(
            auth.frame_request(&req).unwrap(),
            auth.frame_raw(&req_buf[req_head..], true).unwrap()
        );
        let (rep_buf, rep_head) = ps::encode_reply_collapsed(&reply);
        assert!(
            rep_head >= 36,
            "expected >=36B leading headroom, got {rep_head}"
        );
        assert_eq!(
            auth.frame_reply(&reply).unwrap(),
            auth.frame_raw(&rep_buf[rep_head..], false).unwrap()
        );

        auth.send_reply(&mut server, &reply).await.unwrap();
        let decoded_reply = auth.receive_reply(&mut client).await.unwrap();
        assert_eq!(decoded_reply.exchange, req.exchange);
        assert!(matches!(decoded_reply.result, Ok(Response::Revision(6))));
    }
}
