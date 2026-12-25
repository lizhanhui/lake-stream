//! Ordered data keys. Table and namespace are big endian. Only the middle
//! variable component needs escaping: 00 ff is zero, 00 00 terminates it.
//! The final row consumes the remaining bytes, including any zeroes.
use crate::*;
use bytes::{Buf, BufMut, BytesMut};
use std::ops::Range;

pub const VERSION: u8 = 1;
const DATA: u8 = b'D';

fn prefix(table: TableId, ns: u16, key: &[u8]) -> Result<BytesMut> {
    if key.len() > MAX_COMPONENT_BYTES {
        return Err(invalid("oversized partition key"));
    }
    let mut out = BytesMut::with_capacity(10 + key.len());
    out.put_u8(VERSION);
    out.put_u8(DATA);
    out.put_u32(table.0);
    out.put_u16(ns);
    for &byte in key {
        out.put_u8(byte);
        if byte == 0 {
            out.put_u8(255);
        }
    }
    Ok(out)
}

/// Receipts share the routing tuple but are excluded from the data scan space.
pub fn receipt(key: &Key, id: Uuid) -> Result<Bytes> {
    let mut out = group(key.table, &key.partition)?;
    out[1] = b'I';
    out.extend_from_slice(id.as_bytes());
    Ok(out.freeze())
}

fn group(table: TableId, pk: &PartitionKey) -> Result<BytesMut> {
    let mut out = prefix(table, pk.namespace, &pk.key)?;
    out.extend_from_slice(&[0, 0]);
    Ok(out)
}

pub fn encode(key: &Key) -> Result<Bytes> {
    if key.row.len() > MAX_COMPONENT_BYTES {
        return Err(invalid("oversized row key"));
    }
    let mut out = group(key.table, &key.partition)?;
    out.extend_from_slice(&key.row);
    Ok(out.freeze())
}

pub fn decode(mut raw: Bytes) -> Result<Key> {
    let malformed = || {
        CorruptSnafu {
            reason: "invalid ordered data key",
        }
        .build()
    };
    if raw.len() < 10 || raw.get_u8() != VERSION || raw.get_u8() != DATA {
        return Err(malformed());
    }
    let table = TableId(raw.get_u32());
    let ns = raw.get_u16();
    let mut pk = BytesMut::new();
    loop {
        if raw.len() < 2 {
            return Err(malformed());
        }
        let b = raw.get_u8();
        if b == 0 {
            match raw.get_u8() {
                0 => break,
                255 => (),
                _ => return Err(malformed()),
            }
        }
        if pk.len() == MAX_COMPONENT_BYTES {
            return Err(malformed());
        }
        pk.put_u8(b);
    }
    if raw.len() > MAX_COMPONENT_BYTES {
        return Err(malformed());
    }
    Ok(Key::new(table, ns, pk.freeze(), raw))
}

fn prefixed(start: BytesMut) -> Range<Bytes> {
    let start = start.freeze();
    // A version byte below ff guarantees a finite successor even for ff-only suffixes.
    let i = start.iter().rposition(|b| *b != 255).unwrap();
    let mut end = BytesMut::from(&start[..=i]);
    end[i] += 1;
    start..end.freeze()
}

/// Return only the local intersection. A disjoint query is not a successful empty lookup.
pub fn bounds(query: &Query, range: &RangePartition) -> Result<Range<Bytes>> {
    let table = query.table;
    let wrong = || {
        WrongPartitionSnafu {
            partition: range.id,
        }
        .build()
    };
    if table != range.table {
        return Err(wrong());
    }
    let mut span = match &query.scan {
        Scan::Prefix {
            namespace,
            prefix: raw,
        } => {
            let mut span = prefixed(prefix(table, *namespace, raw)?);
            span.start = group(table, &PartitionKey::new(*namespace, raw.clone()))?.freeze();
            span
        }
        Scan::Range {
            namespace,
            start,
            end,
        } => {
            if start >= end {
                return Err(invalid("invalid scan range"));
            }
            group(table, &PartitionKey::new(*namespace, start.clone()))?.freeze()
                ..group(table, &PartitionKey::new(*namespace, end.clone()))?.freeze()
        }
        Scan::Rows { partition, prefix } => {
            if prefix.len() > MAX_COMPONENT_BYTES {
                return Err(invalid("oversized row prefix"));
            }
            let mut p = group(table, partition)?;
            p.extend_from_slice(prefix);
            prefixed(p)
        }
        Scan::RowRange {
            partition,
            start,
            end,
        } => {
            if start.len() > MAX_COMPONENT_BYTES || end.len() > MAX_COMPONENT_BYTES || start >= end
            {
                return Err(invalid("invalid row range"));
            }
            let mut lo = group(table, partition)?;
            lo.extend_from_slice(start);
            let mut hi = group(table, partition)?;
            hi.extend_from_slice(end);
            lo.freeze()..hi.freeze()
        }
    };
    if let Some(lo) = &range.lower {
        span.start = span.start.max(group(table, lo)?.freeze());
    }
    if let Some(hi) = &range.upper {
        span.end = span.end.min(group(table, hi)?.freeze());
    }
    if span.is_empty() {
        return Err(wrong());
    }
    Ok(span)
}
