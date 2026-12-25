use aws_lc_rs::digest;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use partition_api::*;
use std::collections::HashSet;
use uuid::Uuid;

// Separate record types so user scans never expose revisions or retry receipts.
pub const REVISION: &[u8] = &[ordered::VERSION, b'R'];
const VALUE_HEADER: usize = 17;
const FRAME_HEADER: usize = 52;
const ROW_OVERHEAD: usize = 26;
pub const MAX_KEYS: usize = 1024;
pub fn key_bytes(key: &Key, range: &RangePartition) -> Result<Bytes> {
    range.check(key)?;
    ordered::encode(key)
}

pub fn encode(value: &Bytes, revision: u64, expiry: Option<u64>) -> Bytes {
    let mut b = BytesMut::with_capacity(VALUE_HEADER + value.len());
    b.put_u8(1);
    b.put_u64(revision);
    b.put_u64(expiry.unwrap_or(0));
    b.extend_from_slice(value);
    b.freeze()
}
pub fn decode_revision(b: &Bytes) -> Result<u64> {
    if b.len() < VALUE_HEADER || b[0] != 1 {
        return CorruptSnafu {
            reason: "unknown or truncated value",
        }
        .fail();
    }
    let revision = u64::from_be_bytes(b[1..9].try_into().unwrap());
    if revision == 0 {
        return CorruptSnafu {
            reason: "zero revision",
        }
        .fail();
    }
    Ok(revision)
}

pub fn decode_expiry(b: &Bytes) -> Result<Option<u64>> {
    if b.len() < VALUE_HEADER || b[0] != 1 {
        return CorruptSnafu {
            reason: "unknown or truncated value",
        }
        .fail();
    }
    let expiry = u64::from_be_bytes(b[9..17].try_into().unwrap());
    Ok((expiry != 0).then_some(expiry))
}

pub fn decode(mut b: Bytes, now: u64) -> Result<Option<Record>> {
    if b.len() < VALUE_HEADER || b.get_u8() != 1 {
        return CorruptSnafu {
            reason: "unknown or truncated value",
        }
        .fail();
    }
    let revision = b.get_u64();
    let expiry = b.get_u64();
    if revision == 0 {
        return CorruptSnafu {
            reason: "zero revision",
        }
        .fail();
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

pub struct Prepared {
    pub keys: Vec<Bytes>,
    pub receipt: Bytes,
    pub digest: [u8; 32],
}

/// Preflight every row (including both metadata rows) before entering SlateDB.
pub fn prepare(id: Uuid, ops: &[Mutation], range: &RangePartition) -> Result<Prepared> {
    if ops.is_empty() || ops.len() > MAX_KEYS {
        return Err(invalid("invalid batch size"));
    }
    if !ops.iter().any(|op| !op.is_check()) {
        return Err(invalid("batch must contain at least one mutation"));
    }
    let first = &ops[0].key;
    if ops.iter().any(|op| !first.same_group(&op.key)) {
        return MixedGroupsSnafu.fail();
    }
    range.check(first)?;
    let receipt = ordered::receipt(first, id)?;
    let mut budget = FRAME_HEADER + ROW_OVERHEAD * 2 + REVISION.len() + 8 + receipt.len() + 48;
    let mut hash = digest::Context::new(&digest::SHA256);
    let mut seen = HashSet::new();
    let mut keys = Vec::with_capacity(ops.len());
    for op in ops {
        let key = ordered::encode(&op.key)?;
        if !seen.insert(key.clone()) {
            return Err(invalid("duplicate key in batch"));
        }
        if op.is_check() && matches!(op.condition, Condition::Any) {
            return Err(invalid("check requires non-Any condition"));
        }
        if op.expires_at_ms == Some(0) || (op.value().is_none() && op.expires_at_ms.is_some()) {
            return Err(invalid("invalid expiration"));
        }
        let (kind_tag, len) = match &op.action {
            MutationAction::Put(b) => {
                let len = b.len().saturating_add(VALUE_HEADER);
                budget = budget
                    .saturating_add(ROW_OVERHEAD + key.len())
                    .saturating_add(len);
                (0u8, len)
            }
            MutationAction::Delete => {
                budget = budget.saturating_add(ROW_OVERHEAD + key.len());
                (1u8, 0usize)
            }
            MutationAction::Check => (2u8, 0usize),
        };
        if budget > slatedb_wal::MAX_FRAME_BYTES {
            return Err(invalid("batch exceeds WAL limit"));
        }
        hash.update(&[kind_tag]);
        hash.update(&(key.len() as u64).to_be_bytes());
        hash.update(&key);
        match op.condition {
            Condition::Any => hash.update(&[0]),
            Condition::Absent => hash.update(&[1]),
            Condition::Revision(n) => {
                hash.update(&[2]);
                hash.update(&n.to_be_bytes());
            }
        }
        hash.update(&op.expires_at_ms.unwrap_or(0).to_be_bytes());
        hash.update(&(len as u64).to_be_bytes());
        if let MutationAction::Put(v) = &op.action {
            hash.update(v);
        }
        keys.push(key);
    }
    let mut digest_bytes = [0u8; 32];
    digest_bytes.copy_from_slice(hash.finish().as_ref());
    Ok(Prepared {
        keys,
        receipt,
        digest: digest_bytes,
    })
}
