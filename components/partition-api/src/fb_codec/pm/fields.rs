use flatbuffers::{FlatBufferBuilder, ForwardsUOffset, Vector, WIPOffset};

use crate::control::{Enrollment, PartitionSpec, Recovery, Server, TableProfile, WalFenceEvidence};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_range, decode_uuid, encode_range, encode_uuid};
use crate::{Result, invalid};

pub(super) fn encode_server<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    s: &Server,
) -> WIPOffset<fb::ServerInfo<'a>> {
    let incarnation = encode_uuid(fbb, &s.incarnation);
    let endpoint = fbb.create_string(&s.endpoint);
    fb::ServerInfo::create(
        fbb,
        &fb::ServerInfoArgs {
            id: s.id,
            incarnation: Some(incarnation),
            endpoint: Some(endpoint),
        },
    )
}

pub(super) fn decode_server(s: fb::ServerInfo<'_>) -> Result<Server> {
    Ok(Server {
        id: s.id(),
        incarnation: decode_uuid(s.incarnation())?,
        endpoint: s
            .endpoint()
            .ok_or_else(|| invalid("missing ServerInfo.endpoint"))?
            .to_owned(),
    })
}

pub(super) fn encode_enrollment<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    boot: &Enrollment,
) -> WIPOffset<fb::Enrollment<'a>> {
    let args = fb::EnrollmentArgs {
        endpoint: Some(fbb.create_string(&boot.endpoint)),
        incarnation: Some(encode_uuid(fbb, &boot.incarnation)),
        session: Some(encode_uuid(fbb, &boot.session)),
        previous_id: boot.previous_id,
        observed_revision: boot.observed_revision,
    };
    fb::Enrollment::create(fbb, &args)
}

pub(super) fn decode_enrollment(boot: Option<fb::Enrollment<'_>>) -> Result<Enrollment> {
    let boot = boot.ok_or_else(|| invalid("missing Enrollment"))?;
    let endpoint = boot
        .endpoint()
        .ok_or_else(|| invalid("missing Enrollment.endpoint"))?;
    let incarnation = decode_uuid(boot.incarnation())?;
    let session = decode_uuid(boot.session())?;
    if endpoint.trim().is_empty() || incarnation.is_nil() || session.is_nil() {
        return Err(invalid("invalid Enrollment boot identity"));
    }
    Ok(Enrollment {
        endpoint: endpoint.to_owned(),
        incarnation,
        session,
        previous_id: boot.previous_id(),
        observed_revision: boot.observed_revision(),
    })
}

fn encode_partition_spec<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    p: &PartitionSpec,
) -> WIPOffset<fb::PartitionSpec<'a>> {
    let range = encode_range(fbb, &p.range);
    let generation = encode_uuid(fbb, &p.generation);
    let binding = fbb.create_string(&p.binding);
    fb::PartitionSpec::create(
        fbb,
        &fb::PartitionSpecArgs {
            range: Some(range),
            generation: Some(generation),
            binding: Some(binding),
            managed_failover: p.managed_failover,
        },
    )
}

fn decode_partition_spec(p: fb::PartitionSpec<'_>) -> Result<PartitionSpec> {
    Ok(PartitionSpec {
        range: decode_range(
            p.range()
                .ok_or_else(|| invalid("missing PartitionSpec.range"))?,
        ),
        generation: decode_uuid(p.generation())?,
        binding: p
            .binding()
            .ok_or_else(|| invalid("missing PartitionSpec.binding"))?
            .to_owned(),
        managed_failover: p.managed_failover(),
    })
}

pub(super) fn encode_wal_fence<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    f: &WalFenceEvidence,
) -> WIPOffset<fb::WalFenceEvidenceInfo<'a>> {
    fb::WalFenceEvidenceInfo::create(
        fbb,
        &fb::WalFenceEvidenceInfoArgs {
            stream_id: f.stream_id,
            previous_epoch: f.previous_epoch,
            sealed_epoch: f.sealed_epoch,
            committed_end: f.committed_end,
            writer_token: f.writer_token,
        },
    )
}

pub(super) fn decode_wal_fence(f: fb::WalFenceEvidenceInfo<'_>) -> WalFenceEvidence {
    WalFenceEvidence {
        stream_id: f.stream_id(),
        previous_epoch: f.previous_epoch(),
        sealed_epoch: f.sealed_epoch(),
        committed_end: f.committed_end(),
        writer_token: f.writer_token(),
    }
}

pub(super) fn encode_recovery<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &Recovery,
) -> WIPOffset<fb::RecoveryInfo<'a>> {
    fb::RecoveryInfo::create(
        fbb,
        &fb::RecoveryInfoArgs {
            stream_id: r.stream_id,
            previous_epoch: r.previous_epoch,
            sealed_epoch: r.sealed_epoch,
            committed_end: r.committed_end,
            revision: r.revision,
            writer_token: r.writer_token,
            manifest_writer_epoch: r.manifest_writer_epoch,
            manifest_compactor_epoch: r.manifest_compactor_epoch,
        },
    )
}

pub(super) fn decode_recovery(r: fb::RecoveryInfo<'_>) -> Recovery {
    Recovery {
        stream_id: r.stream_id(),
        previous_epoch: r.previous_epoch(),
        sealed_epoch: r.sealed_epoch(),
        committed_end: r.committed_end(),
        revision: r.revision(),
        writer_token: r.writer_token(),
        manifest_writer_epoch: r.manifest_writer_epoch(),
        manifest_compactor_epoch: r.manifest_compactor_epoch(),
    }
}

type Specs<'a> = Vector<'a, ForwardsUOffset<fb::PartitionSpec<'a>>>;

pub(super) fn encode_specs<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    specs: &[PartitionSpec],
) -> WIPOffset<Specs<'a>> {
    let offsets: Vec<_> = specs
        .iter()
        .map(|p| encode_partition_spec(fbb, p))
        .collect();
    fbb.create_vector(&offsets)
}

pub(super) fn decode_specs(specs: Option<Specs<'_>>) -> Result<Vec<PartitionSpec>> {
    specs
        .into_iter()
        .flatten()
        .map(decode_partition_spec)
        .collect()
}

pub(super) fn encode_profile<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    profile: TableProfile,
) -> WIPOffset<fb::TableProfile<'a>> {
    let args = fb::TableProfileArgs {
        storage_class: profile.storage_class,
        replication_factor: profile.replication_factor,
    };
    fb::TableProfile::create(fbb, &args)
}

pub(super) fn decode_profile(
    table_id: u32,
    profile: Option<fb::TableProfile<'_>>,
) -> Result<TableProfile> {
    if table_id == 0 {
        return Err(invalid("TableProfile requires a nonzero table ID"));
    }
    let profile = profile.ok_or_else(|| invalid("missing TableProfile"))?;
    // Managed WALs require S3 (1) or JournalS3 (2), never Memory (0).
    if !matches!(profile.storage_class(), 1 | 2) || profile.replication_factor() == 0 {
        return Err(invalid("invalid TableProfile WAL requirements"));
    }
    Ok(TableProfile {
        storage_class: profile.storage_class(),
        replication_factor: profile.replication_factor(),
    })
}
