//! Finite FIFO replay records live outside message generations. A purge keeps
//! send deduplication and invalidates old attempts without reusing their IDs.
use partition_client::Key;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{Decision, Queue, Store, Version, check, delete, put};
use crate::{Error, Result, attributes};

const WINDOW_MS: u64 = 300_000;

#[derive(Serialize, Deserialize)]
pub(super) struct Replay<T> {
    pub expires: u64,
    pub result: T,
}

pub(super) fn key(q: &Queue, kind: u8, id: &str) -> Key {
    q.group.key([&[b'f', kind][..], id.as_bytes()].concat())
}

fn expiration(key: &Key, expires: u64) -> Key {
    let mut expiry = key.clone();
    expiry.row = [b"fx".as_slice(), &expires.to_be_bytes(), &key.row]
        .concat()
        .into();
    expiry
}

pub(super) fn dedup_id(input: &Value, content: bool) -> Result<String> {
    if let Some(id) = input.get("MessageDeduplicationId") {
        return Ok(attributes::valid_id(id)?.to_owned());
    }
    if !content {
        return Err(Error::MissingParameter);
    }
    let body = input["MessageBody"]
        .as_str()
        .ok_or(Error::MissingParameter)?;
    Ok(Sha256::digest(body.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

impl Decision<'_> {
    pub(super) fn remember<T: Serialize>(
        &mut self,
        key: Key,
        old: Option<Version<Replay<T>>>,
        result: T,
        now: u64,
    ) -> Result<()> {
        let rev = old.as_ref().map(|v| v.rev);
        if let Some(v) = old {
            if v.value.expires > now {
                return Err(Error::Conflict);
            }
            self.ops
                .push(delete(expiration(&key, v.value.expires), v.rev));
        }
        let record = Replay {
            expires: now + WINDOW_MS,
            result,
        };
        self.ops
            .push(put(expiration(&key, record.expires), &(), None)?);
        self.ops.push(put(key, &record, rev)?);
        Ok(())
    }
}

impl Store {
    pub(in crate::queue) async fn expire_replays(&self, q: &Queue) -> Result<()> {
        let guard = self.guard(q).await?;
        let now = self.now()?;
        let mut ops = vec![check(q.group.key(b"Q"), guard.rev)];
        for (index, record) in self.rows(&q.group, b"fx", None, 64).await? {
            let deadline = index.row.get(2..10).ok_or(Error::ServiceUnavailable)?;
            if u64::from_be_bytes(deadline.try_into().unwrap()) > now {
                break;
            }
            let target = &index.row[10..];
            if !target.starts_with(b"fd") && !target.starts_with(b"fa") {
                return Err(Error::ServiceUnavailable);
            }
            // The record and expiry index are written together. A replacement
            // races safely with cleanup because both deletes check that revision.
            ops.push(delete(q.group.key(target), record.revision));
            ops.push(delete(index, record.revision));
        }
        if ops.len() > 1 {
            self.commit(&ops).await?;
        }
        Ok(())
    }
}
