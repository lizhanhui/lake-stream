use super::{Condition, Error, Key, Mutation, Record, Result, invalid};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use uuid::Uuid;

// Separate record types so user scans never expose revisions or retry receipts.
pub const REVISION: &[u8] = b"\x01R";
const VALUE_HEADER: usize = 17;
const FRAME_HEADER: usize = 52;
const ROW_OVERHEAD: usize = 26;
pub const MAX_KEYS: usize = 1024;
pub const MAX_KEY_BYTES: usize = 16 * 1024;

pub fn physical(namespace: u16, key: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(4 + key.len());
    b.extend_from_slice(b"\x01D");
    b.put_u16(namespace);
    b.extend_from_slice(key);
    b.freeze()
}

pub fn key_bytes(key: &Key, shard: u32, count: u32) -> Result<Bytes> {
    if key.key.is_empty() || key.key.len() > MAX_KEY_BYTES || key.route.len() > MAX_KEY_BYTES {
        return Err(invalid("invalid key length"));
    }
    let expected = key.shard(count)?;
    if expected != shard {
        return Err(Error::WrongShard {
            expected,
            local: shard,
        });
    }
    Ok(physical(key.namespace, &key.key))
}

pub fn successor(mut b: Vec<u8>) -> Bytes {
    // The fixed version byte guarantees a finite upper bound, including for ff prefixes.
    while b.last() == Some(&255) {
        b.pop();
    }
    *b.last_mut().unwrap() += 1;
    b.into()
}

pub fn encode(value: &Bytes, revision: u64, expiry: Option<u64>) -> Bytes {
    let mut b = BytesMut::with_capacity(VALUE_HEADER + value.len());
    b.put_u8(1);
    b.put_u64(revision);
    b.put_u64(expiry.unwrap_or(0));
    b.extend_from_slice(value);
    b.freeze()
}
pub fn decode(mut b: Bytes, now: u64) -> Result<Option<Record>> {
    if b.len() < VALUE_HEADER || b.get_u8() != 1 {
        return Err(Error::Corrupt {
            reason: "unknown or truncated value",
        });
    }
    let revision = b.get_u64();
    let expiry = b.get_u64();
    if revision == 0 {
        return Err(Error::Corrupt {
            reason: "zero revision",
        });
    }
    if expiry != 0 && expiry <= now {
        return Ok(None);
    }
    Ok(Some(Record {
        value: b,
        revision,
        expires_at_ms: (expiry != 0).then_some(expiry),
    }))
}

pub fn receipt_key(id: Uuid) -> Bytes {
    let mut b = BytesMut::from(&b"\x01I"[..]);
    b.extend_from_slice(id.as_bytes());
    b.freeze()
}

/// Preflight every row (including both metadata rows) before entering SlateDB.
pub fn prepare(ops: &[Mutation], shard: u32, count: u32) -> Result<(Vec<Bytes>, [u8; 32])> {
    if ops.is_empty() || ops.len() > MAX_KEYS {
        return Err(invalid("invalid batch size"));
    }
    let mut budget = FRAME_HEADER + ROW_OVERHEAD * 2 + REVISION.len() + 8 + 18 + 40;
    let mut hash = Sha256::new();
    let mut seen = HashSet::new();
    let mut keys = Vec::with_capacity(ops.len());
    for op in ops {
        let key = key_bytes(&op.key, shard, count)?;
        if !seen.insert(key.clone()) {
            return Err(invalid("duplicate key in batch"));
        }
        if op.expires_at_ms == Some(0) || (op.value.is_none() && op.expires_at_ms.is_some()) {
            return Err(invalid("invalid expiration"));
        }
        let len = op
            .value
            .as_ref()
            .map_or(0, |b| b.len().saturating_add(VALUE_HEADER));
        budget = budget
            .saturating_add(ROW_OVERHEAD + key.len())
            .saturating_add(len);
        if budget > slatedb_wal::MAX_FRAME_BYTES {
            return Err(invalid("batch exceeds WAL limit"));
        }
        for field in [&key, &op.key.route] {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        match op.condition {
            Condition::Any => hash.update([0]),
            Condition::Absent => hash.update([1]),
            Condition::Revision(n) => {
                hash.update([2]);
                hash.update(n.to_be_bytes());
            }
        }
        hash.update(op.expires_at_ms.unwrap_or(0).to_be_bytes());
        hash.update((len as u64).to_be_bytes());
        if let Some(v) = &op.value {
            hash.update(v);
        }
        keys.push(key);
    }
    Ok((keys, hash.finalize().into()))
}
