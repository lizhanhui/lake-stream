//! FlatBuffers wire codecs for PS data-plane and PM control-plane RPCs.

pub mod pm;
pub mod ps;

use bytes::Bytes;
use flatbuffers::{FlatBufferBuilder, WIPOffset};
use uuid::Uuid;

use crate::fb::lake_stream::partition as fb;
use crate::{Assignment, Key, PartitionId, PartitionKey, RangePartition, Result, TableId, invalid};

pub(crate) fn encode_uuid<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    id: &Uuid,
) -> WIPOffset<flatbuffers::Vector<'a, u8>> {
    fbb.create_vector(id.as_bytes())
}

pub(crate) fn decode_uuid(vec: Option<flatbuffers::Vector<'_, u8>>) -> Result<Uuid> {
    let bytes = vec.ok_or_else(|| invalid("missing UUID bytes"))?.bytes();
    Uuid::from_slice(bytes).map_err(|_| invalid("invalid 16-byte UUID"))
}

pub(crate) fn decode_opt_uuid(vec: Option<flatbuffers::Vector<'_, u8>>) -> Result<Option<Uuid>> {
    match vec {
        None => Ok(None),
        Some(v) if v.bytes().is_empty() => Ok(None),
        Some(v) => Uuid::from_slice(v.bytes())
            .map(Some)
            .map_err(|_| invalid("invalid optional 16-byte UUID")),
    }
}

pub(crate) fn decode_bytes(vec: Option<flatbuffers::Vector<'_, u8>>) -> Bytes {
    match vec {
        Some(v) => Bytes::copy_from_slice(v.bytes()),
        None => Bytes::new(),
    }
}

pub(crate) fn encode_partition_key<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    pk: &PartitionKey,
) -> WIPOffset<fb::PartitionKey<'a>> {
    let key = fbb.create_vector(&pk.key);
    fb::PartitionKey::create(
        fbb,
        &fb::PartitionKeyArgs {
            namespace_id: pk.namespace,
            key: Some(key),
        },
    )
}

pub(crate) fn decode_partition_key(pk: fb::PartitionKey<'_>) -> PartitionKey {
    PartitionKey {
        namespace: pk.namespace_id(),
        key: decode_bytes(pk.key()),
    }
}

pub(crate) fn encode_key<'a>(fbb: &mut FlatBufferBuilder<'a>, key: &Key) -> WIPOffset<fb::Key<'a>> {
    let partition = encode_partition_key(fbb, &key.partition);
    let row = fbb.create_vector(&key.row);
    fb::Key::create(
        fbb,
        &fb::KeyArgs {
            table_id: key.table.0,
            partition: Some(partition),
            row: Some(row),
        },
    )
}

pub(crate) fn decode_key(key: fb::Key<'_>) -> Result<Key> {
    let partition = decode_partition_key(
        key.partition()
            .ok_or_else(|| invalid("missing Key.partition"))?,
    );
    Ok(Key {
        table: TableId(key.table_id()),
        partition,
        row: decode_bytes(key.row()),
    })
}

pub(crate) fn encode_range<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    range: &RangePartition,
) -> WIPOffset<fb::RangePartition<'a>> {
    let lower = range.lower.as_ref().map(|k| encode_partition_key(fbb, k));
    let upper = range.upper.as_ref().map(|k| encode_partition_key(fbb, k));
    fb::RangePartition::create(
        fbb,
        &fb::RangePartitionArgs {
            id: range.id.0,
            table_id: range.table.0,
            lower,
            upper,
        },
    )
}

pub(crate) fn decode_range(range: fb::RangePartition<'_>) -> RangePartition {
    RangePartition {
        id: PartitionId(range.id()),
        table: TableId(range.table_id()),
        lower: range.lower().map(decode_partition_key),
        upper: range.upper().map(decode_partition_key),
    }
}

pub(crate) fn encode_assignment<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    a: &Assignment,
) -> WIPOffset<fb::Assignment<'a>> {
    let range = encode_range(fbb, &a.range);
    let generation = encode_uuid(fbb, &a.generation);
    let incarnation = encode_uuid(fbb, &a.incarnation);
    fb::Assignment::create(
        fbb,
        &fb::AssignmentArgs {
            range: Some(range),
            generation: Some(generation),
            server_id: a.server_id,
            incarnation: Some(incarnation),
            epoch: a.epoch,
        },
    )
}

pub(crate) fn decode_assignment(a: fb::Assignment<'_>) -> Result<Assignment> {
    Ok(Assignment {
        range: decode_range(
            a.range()
                .ok_or_else(|| invalid("missing Assignment.range"))?,
        ),
        generation: decode_uuid(a.generation())?,
        server_id: a.server_id(),
        incarnation: decode_uuid(a.incarnation())?,
        epoch: a.epoch(),
    })
}
