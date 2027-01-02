//! Versioned, big-endian frames. The stream header occupies offset zero; every
//! subsequent offset is already a positive SlateDB WAL ID.
use super::{Config, Result, invalid};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use slatedb::{RowEntry, ValueDeletable};

pub(crate) const MAX_FRAME: usize = 1024 * 1024;

fn finish(mut buf: BytesMut) -> Bytes {
    buf.put_u32(crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &buf) as u32);
    buf.freeze()
}

pub(crate) fn header(config: &Config, id: u32) -> Bytes {
    let mut b = BytesMut::from(&b"LSDB\x01"[..]);
    b.put_u32(id);
    b.put_u128(config.generation);
    b.put_u8(config.replication_factor);
    b.put_u8(config.storage_class.as_u8());
    b.extend_from_slice(config.name.as_bytes());
    finish(b)
}

fn envelope(generation: u128, epoch: u64, id: u64, seq: u64) -> BytesMut {
    let mut b = BytesMut::from(&b"LSW\x01"[..]);
    b.put_u128(generation);
    b.put_u64(epoch);
    b.put_u64(id);
    b.put_u64(seq);
    b
}

pub(crate) fn fence(generation: u128, epoch: u64) -> Bytes {
    // Only the server knows the position at which an epoch change commits.
    let mut b = envelope(generation, epoch, 0, 0);
    b.put_u32(0);
    finish(b)
}

pub(crate) fn encode(generation: u128, epoch: u64, id: u64, rows: &[RowEntry]) -> Result<Bytes> {
    let seq = rows.first().ok_or_else(|| invalid("empty batch"))?.seq;
    if seq == 0 || rows.len() > MAX_FRAME / 10 {
        return Err(invalid("invalid batch"));
    }
    let mut b = envelope(generation, epoch, id, seq);
    b.put_u32(rows.len() as u32);
    for row in rows {
        let (tag, value): (u8, &[u8]) = match &row.value {
            ValueDeletable::Value(v) => (0, v),
            ValueDeletable::Merge(v) => (1, v),
            ValueDeletable::Tombstone => (2, &[]),
        };
        let flags = u8::from(row.create_ts.is_some()) | (u8::from(row.expire_ts.is_some()) << 1);
        let overhead = 10 + 8 * flags.count_ones() as usize + 4;
        if row.seq != seq
            || b.len()
                .saturating_add(row.key.len())
                .saturating_add(value.len())
                > MAX_FRAME - overhead
        {
            return Err(invalid("mixed sequence or oversized batch"));
        }
        b.put_u8(tag);
        b.put_u8(flags);
        b.put_u32(row.key.len() as u32);
        b.put_u32(value.len() as u32);
        if let Some(t) = row.create_ts {
            b.put_i64(t);
        }
        if let Some(t) = row.expire_ts {
            b.put_i64(t);
        }
        b.extend_from_slice(&row.key);
        b.extend_from_slice(value);
    }
    Ok(finish(b))
}

pub(crate) struct Frame {
    pub epoch: u64,
    pub seq: u64,
    pub rows: Vec<RowEntry>,
}

pub(crate) fn decode(mut b: Bytes, generation: u128, id: u64) -> Result<Frame> {
    if !(52..=MAX_FRAME).contains(&b.len()) {
        return Err(invalid("invalid frame length"));
    }
    let mut checksum = b.split_off(b.len() - 4);
    if crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &b) as u32 != checksum.get_u32()
        || &b.split_to(4)[..] != b"LSW\x01"
        || b.get_u128() != generation
    {
        return Err(invalid("wrong WAL generation, version or checksum"));
    }
    let epoch = b.get_u64();
    let position = b.get_u64();
    let seq = b.get_u64();
    let count = b.get_u32() as usize;
    // Legacy empty fences carry a lower-bound prediction, possibly stale.
    // Data frames must always match the assigned position exactly.
    let fence = count == 0 && seq == 0;
    if epoch == 0 || position > id || (!fence && position != id) {
        return Err(invalid("wrong WAL epoch or position"));
    }
    if (count == 0) != (seq == 0) || count > b.len() / 10 {
        return Err(invalid("invalid row count"));
    }
    let mut rows = Vec::with_capacity(count);
    for _ in 0..count {
        if b.len() < 10 {
            return Err(invalid("truncated row"));
        }
        let tag = b.get_u8();
        let flags = b.get_u8();
        let k = b.get_u32() as usize;
        let v = b.get_u32() as usize;
        if flags > 3
            || k.saturating_add(v)
                .saturating_add(8 * flags.count_ones() as usize)
                > b.len()
        {
            return Err(invalid("invalid row length or flags"));
        }
        let create_ts = (flags & 1 != 0).then(|| b.get_i64());
        let expire_ts = (flags & 2 != 0).then(|| b.get_i64());
        let key = b.split_to(k);
        let value = match tag {
            0 => ValueDeletable::Value(b.split_to(v)),
            1 => ValueDeletable::Merge(b.split_to(v)),
            2 if v == 0 => ValueDeletable::Tombstone,
            _ => return Err(invalid("invalid value tag")),
        };
        rows.push(RowEntry {
            key,
            value,
            seq,
            create_ts,
            expire_ts,
        });
    }
    if !b.is_empty() {
        return Err(invalid("trailing bytes"));
    }
    Ok(Frame { epoch, seq, rows })
}
