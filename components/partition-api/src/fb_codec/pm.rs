//! FlatBuffers encoder/decoder for PM control-plane and peer-forwarding RPCs.

use std::collections::BTreeMap;

use flatbuffers::{FlatBufferBuilder, WIPOffset};
use uuid::Uuid;

use crate::control::{
    CatalogSnapshot, Change, Command, ControlView, Directory, Exclusion, Outcome, PartitionMap,
    PartitionSpec, Pending, PmAnswer, PmControlRequest, PmForward, PmPeer, PmReply, PmRequest,
    PsHeartbeat, PsRangeState, PsRangeStatus, Recovery, Rejection, Server, Transfer, TransferKind,
    WalFenceEvidence,
};
use crate::fb::lake_stream::partition as fb;
use crate::{PartitionId, Result, TableId, invalid};

use super::{
    decode_assignment, decode_opt_uuid, decode_range, decode_uuid, encode_assignment, encode_range,
    encode_uuid,
};

fn encode_server<'a>(fbb: &mut FlatBufferBuilder<'a>, s: &Server) -> WIPOffset<fb::ServerInfo<'a>> {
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

fn decode_server(s: fb::ServerInfo<'_>) -> Result<Server> {
    Ok(Server {
        id: s.id(),
        incarnation: decode_uuid(s.incarnation())?,
        endpoint: s
            .endpoint()
            .ok_or_else(|| invalid("missing ServerInfo.endpoint"))?
            .to_owned(),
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

fn encode_wal_fence<'a>(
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

fn decode_wal_fence(f: fb::WalFenceEvidenceInfo<'_>) -> WalFenceEvidence {
    WalFenceEvidence {
        stream_id: f.stream_id(),
        previous_epoch: f.previous_epoch(),
        sealed_epoch: f.sealed_epoch(),
        committed_end: f.committed_end(),
        writer_token: f.writer_token(),
    }
}

fn encode_recovery<'a>(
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

fn decode_recovery(r: fb::RecoveryInfo<'_>) -> Recovery {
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

fn encode_exclusion<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    e: &Exclusion,
) -> WIPOffset<fb::ExclusionInfo<'a>> {
    match e {
        Exclusion::Drained { revision } => fb::ExclusionInfo::create(
            fbb,
            &fb::ExclusionInfoArgs {
                kind: fb::ExclusionKind::Drained,
                revision: *revision,
                wal_evidence: None,
                manifest_evidence: None,
                writer_token: 0,
            },
        ),
        Exclusion::External {
            wal_evidence,
            manifest_evidence,
        } => {
            let wal = fbb.create_string(wal_evidence);
            let manifest = fbb.create_string(manifest_evidence);
            fb::ExclusionInfo::create(
                fbb,
                &fb::ExclusionInfoArgs {
                    kind: fb::ExclusionKind::External,
                    revision: 0,
                    wal_evidence: Some(wal),
                    manifest_evidence: Some(manifest),
                    writer_token: 0,
                },
            )
        }
        Exclusion::AutoFencing { writer_token } => fb::ExclusionInfo::create(
            fbb,
            &fb::ExclusionInfoArgs {
                kind: fb::ExclusionKind::AutoFencing,
                revision: 0,
                wal_evidence: None,
                manifest_evidence: None,
                writer_token: *writer_token,
            },
        ),
    }
}

fn decode_exclusion(e: fb::ExclusionInfo<'_>) -> Result<Exclusion> {
    match e.kind() {
        fb::ExclusionKind::Drained => Ok(Exclusion::Drained {
            revision: e.revision(),
        }),
        fb::ExclusionKind::External => Ok(Exclusion::External {
            wal_evidence: e.wal_evidence().unwrap_or_default().to_owned(),
            manifest_evidence: e.manifest_evidence().unwrap_or_default().to_owned(),
        }),
        fb::ExclusionKind::AutoFencing => Ok(Exclusion::AutoFencing {
            writer_token: e.writer_token(),
        }),
        _ => Err(invalid("unknown ExclusionKind")),
    }
}

fn encode_transfer<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    t: &Transfer,
) -> WIPOffset<fb::TransferInfo<'a>> {
    let operation = encode_uuid(fbb, &t.operation);
    let source = encode_assignment(fbb, &t.source);
    let source_session = encode_uuid(fbb, &t.source_session);
    let target = encode_assignment(fbb, &t.target);
    let exclusion = t.exclusion.as_ref().map(|e| encode_exclusion(fbb, e));
    let recovery = t.recovery.as_ref().map(|r| encode_recovery(fbb, r));
    let wal_fence = t.wal_fence.as_ref().map(|w| encode_wal_fence(fbb, w));
    let kind = match t.kind {
        TransferKind::Planned => fb::TransferKind::Planned,
        TransferKind::Failover => fb::TransferKind::Failover,
    };
    fb::TransferInfo::create(
        fbb,
        &fb::TransferInfoArgs {
            operation: Some(operation),
            source: Some(source),
            source_session: Some(source_session),
            target: Some(target),
            exclusion,
            recovery,
            kind,
            target_writer_token: t.target_writer_token,
            wal_fence,
        },
    )
}

fn decode_transfer(t: fb::TransferInfo<'_>) -> Result<Transfer> {
    let kind = match t.kind() {
        fb::TransferKind::Planned => TransferKind::Planned,
        fb::TransferKind::Failover => TransferKind::Failover,
        _ => return Err(invalid("unknown TransferKind")),
    };
    Ok(Transfer {
        operation: decode_uuid(t.operation())?,
        kind,
        source: decode_assignment(
            t.source()
                .ok_or_else(|| invalid("missing TransferInfo.source"))?,
        )?,
        source_session: decode_uuid(t.source_session())?,
        target: decode_assignment(
            t.target()
                .ok_or_else(|| invalid("missing TransferInfo.target"))?,
        )?,
        target_writer_token: t.target_writer_token(),
        exclusion: t.exclusion().map(decode_exclusion).transpose()?,
        wal_fence: t.wal_fence().map(decode_wal_fence),
        recovery: t.recovery().map(decode_recovery),
    })
}

fn encode_pending<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    p: &Pending,
) -> WIPOffset<fb::PendingInfo<'a>> {
    let operation = encode_uuid(fbb, &p.operation);
    let assignment = encode_assignment(fbb, &p.assignment);
    let session = p.session.as_ref().map(|s| encode_uuid(fbb, s));
    fb::PendingInfo::create(
        fbb,
        &fb::PendingInfoArgs {
            operation: Some(operation),
            assignment: Some(assignment),
            session,
            writer_token: p.writer_token,
            fencing: p.fencing,
        },
    )
}

fn decode_pending(p: fb::PendingInfo<'_>) -> Result<Pending> {
    Ok(Pending {
        operation: decode_uuid(p.operation())?,
        assignment: decode_assignment(
            p.assignment()
                .ok_or_else(|| invalid("missing PendingInfo.assignment"))?,
        )?,
        session: decode_opt_uuid(p.session())?,
        writer_token: p.writer_token(),
        fencing: p.fencing(),
    })
}

fn encode_u64_pairs<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    map: &BTreeMap<u64, u64>,
) -> WIPOffset<flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::U64PairEntry<'a>>>> {
    let offsets: Vec<_> = map
        .iter()
        .map(|(&partition_id, &value)| {
            fb::U64PairEntry::create(
                fbb,
                &fb::U64PairEntryArgs {
                    partition_id,
                    value,
                },
            )
        })
        .collect();
    fbb.create_vector(&offsets)
}

fn decode_u64_pairs(
    vec: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::U64PairEntry<'_>>>>,
) -> BTreeMap<u64, u64> {
    let mut out = BTreeMap::new();
    if let Some(entries) = vec {
        for e in entries {
            out.insert(e.partition_id(), e.value());
        }
    }
    out
}

fn encode_map<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    map: &PartitionMap,
) -> WIPOffset<fb::PartitionMap<'a>> {
    let table_offsets: Vec<_> = map
        .tables
        .iter()
        .map(|(&table_id, specs)| {
            let spec_offsets: Vec<_> = specs
                .iter()
                .map(|p| encode_partition_spec(fbb, p))
                .collect();
            let partitions = fbb.create_vector(&spec_offsets);
            fb::TablePartitionsEntry::create(
                fbb,
                &fb::TablePartitionsEntryArgs {
                    table_id,
                    partitions: Some(partitions),
                },
            )
        })
        .collect();
    let tables = fbb.create_vector(&table_offsets);

    let server_offsets: Vec<_> = map
        .servers
        .values()
        .map(|s| encode_server(fbb, s))
        .collect();
    let servers = fbb.create_vector(&server_offsets);

    let route_offsets: Vec<_> = map
        .routes
        .iter()
        .map(|(&partition_id, a)| {
            let assignment = encode_assignment(fbb, a);
            fb::RouteEntry::create(
                fbb,
                &fb::RouteEntryArgs {
                    partition_id,
                    assignment: Some(assignment),
                },
            )
        })
        .collect();
    let routes = fbb.create_vector(&route_offsets);

    fb::PartitionMap::create(
        fbb,
        &fb::PartitionMapArgs {
            revision: map.revision,
            tables: Some(tables),
            servers: Some(servers),
            routes: Some(routes),
        },
    )
}

fn decode_map(m: fb::PartitionMap<'_>) -> Result<PartitionMap> {
    let mut tables = BTreeMap::new();
    if let Some(entries) = m.tables() {
        for entry in entries {
            let specs = entry
                .partitions()
                .map(|vec| {
                    vec.iter()
                        .map(decode_partition_spec)
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?
                .unwrap_or_default();
            tables.insert(entry.table_id(), specs);
        }
    }
    let mut servers = BTreeMap::new();
    if let Some(entries) = m.servers() {
        for s in entries {
            let server = decode_server(s)?;
            servers.insert(server.id, server);
        }
    }
    let mut routes = BTreeMap::new();
    if let Some(entries) = m.routes() {
        for entry in entries {
            let a = decode_assignment(
                entry
                    .assignment()
                    .ok_or_else(|| invalid("missing RouteEntry.assignment"))?,
            )?;
            routes.insert(entry.partition_id(), a);
        }
    }
    Ok(PartitionMap {
        revision: m.revision(),
        tables,
        servers,
        routes,
    })
}

#[allow(clippy::type_complexity)]
fn encode_catalog_maps<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    pending: &BTreeMap<u64, Pending>,
    sessions: &BTreeMap<u64, Uuid>,
    transfers: &BTreeMap<u64, Transfer>,
) -> (
    WIPOffset<flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::PendingEntry<'a>>>>,
    WIPOffset<flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::SessionEntry<'a>>>>,
    WIPOffset<flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::TransferEntry<'a>>>>,
) {
    let pending_offsets: Vec<_> = pending
        .iter()
        .map(|(&partition_id, p)| {
            let pending = encode_pending(fbb, p);
            fb::PendingEntry::create(
                fbb,
                &fb::PendingEntryArgs {
                    partition_id,
                    pending: Some(pending),
                },
            )
        })
        .collect();
    let session_offsets: Vec<_> = sessions
        .iter()
        .map(|(&partition_id, s)| {
            let session = encode_uuid(fbb, s);
            fb::SessionEntry::create(
                fbb,
                &fb::SessionEntryArgs {
                    partition_id,
                    session: Some(session),
                },
            )
        })
        .collect();
    let transfer_offsets: Vec<_> = transfers
        .iter()
        .map(|(&partition_id, t)| {
            let transfer = encode_transfer(fbb, t);
            fb::TransferEntry::create(
                fbb,
                &fb::TransferEntryArgs {
                    partition_id,
                    transfer: Some(transfer),
                },
            )
        })
        .collect();
    (
        fbb.create_vector(&pending_offsets),
        fbb.create_vector(&session_offsets),
        fbb.create_vector(&transfer_offsets),
    )
}

#[allow(clippy::type_complexity)]
fn decode_catalog_maps(
    pending_vec: Option<
        flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::PendingEntry<'_>>>,
    >,
    sessions_vec: Option<
        flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::SessionEntry<'_>>>,
    >,
    transfers_vec: Option<
        flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::TransferEntry<'_>>>,
    >,
) -> Result<(
    BTreeMap<u64, Pending>,
    BTreeMap<u64, Uuid>,
    BTreeMap<u64, Transfer>,
)> {
    let mut pending = BTreeMap::new();
    if let Some(entries) = pending_vec {
        for e in entries {
            let p = decode_pending(
                e.pending()
                    .ok_or_else(|| invalid("missing PendingEntry.pending"))?,
            )?;
            pending.insert(e.partition_id(), p);
        }
    }
    let mut sessions = BTreeMap::new();
    if let Some(entries) = sessions_vec {
        for e in entries {
            sessions.insert(e.partition_id(), decode_uuid(e.session())?);
        }
    }
    let mut transfers = BTreeMap::new();
    if let Some(entries) = transfers_vec {
        for e in entries {
            let t = decode_transfer(
                e.transfer()
                    .ok_or_else(|| invalid("missing TransferEntry.transfer"))?,
            )?;
            transfers.insert(e.partition_id(), t);
        }
    }
    Ok((pending, sessions, transfers))
}

fn encode_directory<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    d: &Directory,
) -> WIPOffset<fb::Directory<'a>> {
    let map = encode_map(fbb, &d.map);
    let (pending, sessions, transfers) =
        encode_catalog_maps(fbb, &d.pending, &d.sessions, &d.transfers);
    let writer_tokens = encode_u64_pairs(fbb, &d.writer_tokens);
    let recovery_floors = encode_u64_pairs(fbb, &d.recovery_floors);
    fb::Directory::create(
        fbb,
        &fb::DirectoryArgs {
            term: d.term,
            map: Some(map),
            pending: Some(pending),
            sessions: Some(sessions),
            transfers: Some(transfers),
            writer_tokens: Some(writer_tokens),
            recovery_floors: Some(recovery_floors),
        },
    )
}

fn decode_directory(d: fb::Directory<'_>) -> Result<Directory> {
    let map = decode_map(d.map().ok_or_else(|| invalid("missing Directory.map"))?)?;
    let (pending, sessions, transfers) =
        decode_catalog_maps(d.pending(), d.sessions(), d.transfers())?;
    let writer_tokens = decode_u64_pairs(d.writer_tokens());
    let recovery_floors = decode_u64_pairs(d.recovery_floors());
    Ok(Directory {
        term: d.term(),
        map,
        pending,
        sessions,
        transfers,
        writer_tokens,
        recovery_floors,
    })
}

fn encode_view<'a>(fbb: &mut FlatBufferBuilder<'a>, v: &ControlView) -> WIPOffset<fb::PmView<'a>> {
    let map = encode_map(fbb, &v.catalog.map);
    let (pending, sessions, transfers) = encode_catalog_maps(
        fbb,
        &v.catalog.pending,
        &v.catalog.sessions,
        &v.catalog.transfers,
    );
    let writer_tokens = encode_u64_pairs(fbb, &v.catalog.writer_tokens);
    let recovery_floors = encode_u64_pairs(fbb, &v.catalog.recovery_floors);
    let receipt_offsets: Vec<_> = v
        .catalog
        .receipts
        .iter()
        .map(|(req_id, (digest, rev))| {
            let request_id = encode_uuid(fbb, req_id);
            let digest = fbb.create_vector(digest);
            fb::ReceiptEntry::create(
                fbb,
                &fb::ReceiptEntryArgs {
                    request_id: Some(request_id),
                    digest: Some(digest),
                    revision: *rev,
                },
            )
        })
        .collect();
    let receipts = fbb.create_vector(&receipt_offsets);
    let catalog = fb::CatalogSnapshot::create(
        fbb,
        &fb::CatalogSnapshotArgs {
            map: Some(map),
            pending: Some(pending),
            sessions: Some(sessions),
            transfers: Some(transfers),
            receipts: Some(receipts),
            writer_tokens: Some(writer_tokens),
            recovery_floors: Some(recovery_floors),
        },
    );
    fb::PmView::create(
        fbb,
        &fb::PmViewArgs {
            term: v.term,
            catalog: Some(catalog),
        },
    )
}

fn decode_view(v: fb::PmView<'_>) -> Result<ControlView> {
    let c = v
        .catalog()
        .ok_or_else(|| invalid("missing PmView.catalog"))?;
    let map = decode_map(
        c.map()
            .ok_or_else(|| invalid("missing CatalogSnapshot.map"))?,
    )?;
    let (pending, sessions, transfers) =
        decode_catalog_maps(c.pending(), c.sessions(), c.transfers())?;
    let writer_tokens = decode_u64_pairs(c.writer_tokens());
    let recovery_floors = decode_u64_pairs(c.recovery_floors());
    let mut receipts = BTreeMap::new();
    if let Some(entries) = c.receipts() {
        for e in entries {
            let id = decode_uuid(e.request_id())?;
            let digest: [u8; 32] = e
                .digest()
                .ok_or_else(|| invalid("missing ReceiptEntry.digest"))?
                .bytes()
                .try_into()
                .map_err(|_| invalid("invalid 32-byte receipt digest"))?;
            receipts.insert(id, (digest, e.revision()));
        }
    }
    Ok(ControlView {
        term: v.term(),
        catalog: CatalogSnapshot {
            map,
            pending,
            sessions,
            transfers,
            writer_tokens,
            recovery_floors,
            receipts,
        },
    })
}

fn encode_command<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    cmd: &Command,
) -> WIPOffset<fb::PmCommand<'a>> {
    let request = encode_uuid(fbb, &cmd.request);
    let (change_type, change) = match &cmd.change {
        Change::Bootstrap { table, partitions } => {
            let offsets: Vec<_> = partitions
                .iter()
                .map(|p| encode_partition_spec(fbb, p))
                .collect();
            let partitions = fbb.create_vector(&offsets);
            let c = fb::ChangeBootstrap::create(
                fbb,
                &fb::ChangeBootstrapArgs {
                    table_id: table.0,
                    partitions: Some(partitions),
                },
            );
            (fb::ChangeSpec::ChangeBootstrap, c.as_union_value())
        }
        Change::Register(server) => {
            let server = encode_server(fbb, server);
            let c = fb::ChangeRegister::create(
                fbb,
                &fb::ChangeRegisterArgs {
                    server: Some(server),
                },
            );
            (fb::ChangeSpec::ChangeRegister, c.as_union_value())
        }
        Change::Assign {
            partition,
            expected_epoch,
            server_id,
            incarnation,
        } => {
            let incarnation = encode_uuid(fbb, incarnation);
            let c = fb::ChangeAssign::create(
                fbb,
                &fb::ChangeAssignArgs {
                    partition_id: partition.0,
                    expected_epoch: *expected_epoch,
                    server_id: *server_id,
                    incarnation: Some(incarnation),
                },
            );
            (fb::ChangeSpec::ChangeAssign, c.as_union_value())
        }
        Change::Claim {
            partition,
            operation,
            session,
            incarnation,
        } => {
            let operation = encode_uuid(fbb, operation);
            let session = encode_uuid(fbb, session);
            let incarnation = encode_uuid(fbb, incarnation);
            let c = fb::ChangeClaim::create(
                fbb,
                &fb::ChangeClaimArgs {
                    partition_id: partition.0,
                    operation: Some(operation),
                    session: Some(session),
                    incarnation: Some(incarnation),
                },
            );
            (fb::ChangeSpec::ChangeClaim, c.as_union_value())
        }
        Change::BeginMove {
            partition,
            expected_epoch,
            target,
            incarnation,
        } => {
            let incarnation = encode_uuid(fbb, incarnation);
            let c = fb::ChangeBeginMove::create(
                fbb,
                &fb::ChangeBeginMoveArgs {
                    partition_id: partition.0,
                    expected_epoch: *expected_epoch,
                    target: *target,
                    incarnation: Some(incarnation),
                },
            );
            (fb::ChangeSpec::ChangeBeginMove, c.as_union_value())
        }
        Change::Release {
            partition,
            operation,
            session,
            revision,
        } => {
            let operation = encode_uuid(fbb, operation);
            let session = encode_uuid(fbb, session);
            let c = fb::ChangeRelease::create(
                fbb,
                &fb::ChangeReleaseArgs {
                    partition_id: partition.0,
                    operation: Some(operation),
                    session: Some(session),
                    revision: *revision,
                },
            );
            (fb::ChangeSpec::ChangeRelease, c.as_union_value())
        }
        Change::ConfirmIsolation {
            partition,
            operation,
            source_epoch,
            wal_evidence,
            manifest_evidence,
        } => {
            let operation = encode_uuid(fbb, operation);
            let wal = fbb.create_string(wal_evidence);
            let manifest = fbb.create_string(manifest_evidence);
            let c = fb::ChangeConfirmIsolation::create(
                fbb,
                &fb::ChangeConfirmIsolationArgs {
                    partition_id: partition.0,
                    operation: Some(operation),
                    source_epoch: *source_epoch,
                    wal_evidence: Some(wal),
                    manifest_evidence: Some(manifest),
                },
            );
            (fb::ChangeSpec::ChangeConfirmIsolation, c.as_union_value())
        }
        Change::SetManagedFailover { partition, enabled } => {
            let c = fb::ChangeSetManagedFailover::create(
                fbb,
                &fb::ChangeSetManagedFailoverArgs {
                    partition_id: partition.0,
                    enabled: *enabled,
                },
            );
            (fb::ChangeSpec::ChangeSetManagedFailover, c.as_union_value())
        }
        Change::BeginFailover {
            partition,
            expected_epoch,
            target,
            incarnation,
        } => {
            let incarnation = encode_uuid(fbb, incarnation);
            let c = fb::ChangeBeginFailover::create(
                fbb,
                &fb::ChangeBeginFailoverArgs {
                    partition_id: partition.0,
                    expected_epoch: *expected_epoch,
                    target: *target,
                    incarnation: Some(incarnation),
                },
            );
            (fb::ChangeSpec::ChangeBeginFailover, c.as_union_value())
        }
        Change::GrantFencing {
            partition,
            operation,
            source_epoch,
        } => {
            let operation = encode_uuid(fbb, operation);
            let c = fb::ChangeGrantFencing::create(
                fbb,
                &fb::ChangeGrantFencingArgs {
                    partition_id: partition.0,
                    operation: Some(operation),
                    source_epoch: *source_epoch,
                },
            );
            (fb::ChangeSpec::ChangeGrantFencing, c.as_union_value())
        }
        Change::RetargetPending {
            partition,
            operation,
            expected_target,
            new_target,
            new_incarnation,
        } => {
            let operation = encode_uuid(fbb, operation);
            let new_incarnation = encode_uuid(fbb, new_incarnation);
            let c = fb::ChangeRetargetPending::create(
                fbb,
                &fb::ChangeRetargetPendingArgs {
                    partition_id: partition.0,
                    operation: Some(operation),
                    expected_target: *expected_target,
                    new_target: *new_target,
                    new_incarnation: Some(new_incarnation),
                },
            );
            (fb::ChangeSpec::ChangeRetargetPending, c.as_union_value())
        }
        Change::RecordWalFence {
            partition,
            operation,
            session,
            fence,
        } => {
            let operation = encode_uuid(fbb, operation);
            let session = encode_uuid(fbb, session);
            let fence = encode_wal_fence(fbb, fence);
            let c = fb::ChangeRecordWalFence::create(
                fbb,
                &fb::ChangeRecordWalFenceArgs {
                    partition_id: partition.0,
                    operation: Some(operation),
                    session: Some(session),
                    fence: Some(fence),
                },
            );
            (fb::ChangeSpec::ChangeRecordWalFence, c.as_union_value())
        }
        Change::Ready {
            session,
            recovery,
            partition,
            operation,
            epoch,
            server_id,
            incarnation,
        } => {
            let session = encode_uuid(fbb, session);
            let recovery = recovery.as_ref().map(|r| encode_recovery(fbb, r));
            let operation = encode_uuid(fbb, operation);
            let incarnation = encode_uuid(fbb, incarnation);
            let c = fb::ChangeReady::create(
                fbb,
                &fb::ChangeReadyArgs {
                    session: Some(session),
                    recovery,
                    partition_id: partition.0,
                    operation: Some(operation),
                    epoch: *epoch,
                    server_id: *server_id,
                    incarnation: Some(incarnation),
                },
            );
            (fb::ChangeSpec::ChangeReady, c.as_union_value())
        }
    };
    fb::PmCommand::create(
        fbb,
        &fb::PmCommandArgs {
            term: cmd.term,
            request: Some(request),
            expected_revision: cmd.expected_revision,
            change_type,
            change: Some(change),
        },
    )
}

fn decode_command(cmd: fb::PmCommand<'_>) -> Result<Command> {
    let request = decode_uuid(cmd.request())?;
    let change = match cmd.change_type() {
        fb::ChangeSpec::ChangeBootstrap => {
            let c = cmd
                .change_as_change_bootstrap()
                .ok_or_else(|| invalid("missing ChangeBootstrap"))?;
            let partitions = c
                .partitions()
                .map(|vec| {
                    vec.iter()
                        .map(decode_partition_spec)
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?
                .unwrap_or_default();
            Change::Bootstrap {
                table: TableId(c.table_id()),
                partitions,
            }
        }
        fb::ChangeSpec::ChangeRegister => {
            let c = cmd
                .change_as_change_register()
                .ok_or_else(|| invalid("missing ChangeRegister"))?;
            Change::Register(decode_server(
                c.server()
                    .ok_or_else(|| invalid("missing ChangeRegister.server"))?,
            )?)
        }
        fb::ChangeSpec::ChangeAssign => {
            let c = cmd
                .change_as_change_assign()
                .ok_or_else(|| invalid("missing ChangeAssign"))?;
            Change::Assign {
                partition: PartitionId(c.partition_id()),
                expected_epoch: c.expected_epoch(),
                server_id: c.server_id(),
                incarnation: decode_uuid(c.incarnation())?,
            }
        }
        fb::ChangeSpec::ChangeClaim => {
            let c = cmd
                .change_as_change_claim()
                .ok_or_else(|| invalid("missing ChangeClaim"))?;
            Change::Claim {
                partition: PartitionId(c.partition_id()),
                operation: decode_uuid(c.operation())?,
                session: decode_uuid(c.session())?,
                incarnation: decode_uuid(c.incarnation())?,
            }
        }
        fb::ChangeSpec::ChangeBeginMove => {
            let c = cmd
                .change_as_change_begin_move()
                .ok_or_else(|| invalid("missing ChangeBeginMove"))?;
            Change::BeginMove {
                partition: PartitionId(c.partition_id()),
                expected_epoch: c.expected_epoch(),
                target: c.target(),
                incarnation: decode_uuid(c.incarnation())?,
            }
        }
        fb::ChangeSpec::ChangeRelease => {
            let c = cmd
                .change_as_change_release()
                .ok_or_else(|| invalid("missing ChangeRelease"))?;
            Change::Release {
                partition: PartitionId(c.partition_id()),
                operation: decode_uuid(c.operation())?,
                session: decode_uuid(c.session())?,
                revision: c.revision(),
            }
        }
        fb::ChangeSpec::ChangeConfirmIsolation => {
            let c = cmd
                .change_as_change_confirm_isolation()
                .ok_or_else(|| invalid("missing ChangeConfirmIsolation"))?;
            Change::ConfirmIsolation {
                partition: PartitionId(c.partition_id()),
                operation: decode_uuid(c.operation())?,
                source_epoch: c.source_epoch(),
                wal_evidence: c.wal_evidence().unwrap_or_default().to_owned(),
                manifest_evidence: c.manifest_evidence().unwrap_or_default().to_owned(),
            }
        }
        fb::ChangeSpec::ChangeSetManagedFailover => {
            let c = cmd
                .change_as_change_set_managed_failover()
                .ok_or_else(|| invalid("missing ChangeSetManagedFailover"))?;
            Change::SetManagedFailover {
                partition: PartitionId(c.partition_id()),
                enabled: c.enabled(),
            }
        }
        fb::ChangeSpec::ChangeBeginFailover => {
            let c = cmd
                .change_as_change_begin_failover()
                .ok_or_else(|| invalid("missing ChangeBeginFailover"))?;
            Change::BeginFailover {
                partition: PartitionId(c.partition_id()),
                expected_epoch: c.expected_epoch(),
                target: c.target(),
                incarnation: decode_uuid(c.incarnation())?,
            }
        }
        fb::ChangeSpec::ChangeGrantFencing => {
            let c = cmd
                .change_as_change_grant_fencing()
                .ok_or_else(|| invalid("missing ChangeGrantFencing"))?;
            Change::GrantFencing {
                partition: PartitionId(c.partition_id()),
                operation: decode_uuid(c.operation())?,
                source_epoch: c.source_epoch(),
            }
        }
        fb::ChangeSpec::ChangeRetargetPending => {
            let c = cmd
                .change_as_change_retarget_pending()
                .ok_or_else(|| invalid("missing ChangeRetargetPending"))?;
            Change::RetargetPending {
                partition: PartitionId(c.partition_id()),
                operation: decode_uuid(c.operation())?,
                expected_target: c.expected_target(),
                new_target: c.new_target(),
                new_incarnation: decode_uuid(c.new_incarnation())?,
            }
        }
        fb::ChangeSpec::ChangeRecordWalFence => {
            let c = cmd
                .change_as_change_record_wal_fence()
                .ok_or_else(|| invalid("missing ChangeRecordWalFence"))?;
            Change::RecordWalFence {
                partition: PartitionId(c.partition_id()),
                operation: decode_uuid(c.operation())?,
                session: decode_uuid(c.session())?,
                fence: decode_wal_fence(
                    c.fence()
                        .ok_or_else(|| invalid("missing ChangeRecordWalFence.fence"))?,
                ),
            }
        }
        fb::ChangeSpec::ChangeReady => {
            let c = cmd
                .change_as_change_ready()
                .ok_or_else(|| invalid("missing ChangeReady"))?;
            Change::Ready {
                session: decode_uuid(c.session())?,
                recovery: c.recovery().map(decode_recovery),
                partition: PartitionId(c.partition_id()),
                operation: decode_uuid(c.operation())?,
                epoch: c.epoch(),
                server_id: c.server_id(),
                incarnation: decode_uuid(c.incarnation())?,
            }
        }
        _ => return Err(invalid("unknown PmCommand.change_type")),
    };
    Ok(Command {
        term: cmd.term(),
        request,
        expected_revision: cmd.expected_revision(),
        change,
    })
}

fn encode_outcome<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    outcome: &Outcome,
) -> WIPOffset<fb::PmOutcome<'a>> {
    match outcome {
        Ok(revision) => fb::PmOutcome::create(
            fbb,
            &fb::PmOutcomeArgs {
                ok: true,
                revision: *revision,
                rejection: fb::RejectionKind::StaleTerm,
            },
        ),
        Err(rej) => {
            let rejection = match rej {
                Rejection::StaleTerm => fb::RejectionKind::StaleTerm,
                Rejection::StaleRevision => fb::RejectionKind::StaleRevision,
                Rejection::InvalidLayout => fb::RejectionKind::InvalidLayout,
                Rejection::InvalidServer => fb::RejectionKind::InvalidServer,
                Rejection::UnknownPartition => fb::RejectionKind::UnknownPartition,
                Rejection::AlreadyExists => fb::RejectionKind::AlreadyExists,
                Rejection::Busy => fb::RejectionKind::Busy,
                Rejection::StaleAssignment => fb::RejectionKind::StaleAssignment,
                Rejection::InvalidRequest => fb::RejectionKind::InvalidRequest,
                Rejection::RequestMismatch => fb::RejectionKind::RequestMismatch,
                Rejection::Capacity => fb::RejectionKind::Capacity,
            };
            fb::PmOutcome::create(
                fbb,
                &fb::PmOutcomeArgs {
                    ok: false,
                    revision: 0,
                    rejection,
                },
            )
        }
    }
}

fn decode_outcome(o: fb::PmOutcome<'_>) -> Result<Outcome> {
    if o.ok() {
        return Ok(Ok(o.revision()));
    }
    let rej = match o.rejection() {
        fb::RejectionKind::StaleTerm => Rejection::StaleTerm,
        fb::RejectionKind::StaleRevision => Rejection::StaleRevision,
        fb::RejectionKind::InvalidLayout => Rejection::InvalidLayout,
        fb::RejectionKind::InvalidServer => Rejection::InvalidServer,
        fb::RejectionKind::UnknownPartition => Rejection::UnknownPartition,
        fb::RejectionKind::AlreadyExists => Rejection::AlreadyExists,
        fb::RejectionKind::Busy => Rejection::Busy,
        fb::RejectionKind::StaleAssignment => Rejection::StaleAssignment,
        fb::RejectionKind::InvalidRequest => Rejection::InvalidRequest,
        fb::RejectionKind::RequestMismatch => Rejection::RequestMismatch,
        fb::RejectionKind::Capacity => Rejection::Capacity,
        _ => return Err(invalid("unknown RejectionKind")),
    };
    Ok(Err(rej))
}

fn encode_ps_heartbeat<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    h: &PsHeartbeat,
) -> WIPOffset<fb::PsHeartbeatInfo<'a>> {
    let incarnation = encode_uuid(fbb, &h.incarnation);
    let session = encode_uuid(fbb, &h.session);
    let endpoint = fbb.create_string(&h.endpoint);
    let failure_domain = fbb.create_string(&h.failure_domain);
    let range_offsets: Vec<_> = h
        .ranges
        .iter()
        .map(|r| {
            let operation = r.operation.as_ref().map(|op| encode_uuid(fbb, op));
            let error = fbb.create_string(&r.error);
            let state = match r.state {
                PsRangeState::Serving => fb::PsRangeStateKind::Serving,
                PsRangeState::Loading => fb::PsRangeStateKind::Loading,
                PsRangeState::Failed => fb::PsRangeStateKind::Failed,
            };
            fb::PsRangeStatusInfo::create(
                fbb,
                &fb::PsRangeStatusInfoArgs {
                    partition_id: r.partition_id,
                    epoch: r.epoch,
                    operation,
                    state,
                    error: Some(error),
                },
            )
        })
        .collect();
    let ranges = fbb.create_vector(&range_offsets);
    fb::PsHeartbeatInfo::create(
        fbb,
        &fb::PsHeartbeatInfoArgs {
            server_id: h.server_id,
            incarnation: Some(incarnation),
            session: Some(session),
            endpoint: Some(endpoint),
            ready: h.ready,
            draining: h.draining,
            failure_domain: Some(failure_domain),
            storage_class: h.storage_class,
            replication_factor: h.replication_factor,
            capacity_ranges: h.capacity_ranges,
            hosted_ranges: h.hosted_ranges,
            supports_managed_failover: h.supports_managed_failover,
            ranges: Some(ranges),
        },
    )
}

fn decode_ps_heartbeat(h: fb::PsHeartbeatInfo<'_>) -> Result<PsHeartbeat> {
    let mut ranges = Vec::new();
    if let Some(entries) = h.ranges() {
        for r in entries {
            let state = match r.state() {
                fb::PsRangeStateKind::Serving => PsRangeState::Serving,
                fb::PsRangeStateKind::Loading => PsRangeState::Loading,
                fb::PsRangeStateKind::Failed => PsRangeState::Failed,
                _ => return Err(invalid("unknown PsRangeStateKind")),
            };
            ranges.push(PsRangeStatus {
                partition_id: r.partition_id(),
                epoch: r.epoch(),
                operation: decode_opt_uuid(r.operation())?,
                state,
                error: r.error().unwrap_or_default().to_owned(),
            });
        }
    }
    Ok(PsHeartbeat {
        server_id: h.server_id(),
        incarnation: decode_uuid(h.incarnation())?,
        session: decode_uuid(h.session())?,
        endpoint: h.endpoint().unwrap_or_default().to_owned(),
        ready: h.ready(),
        draining: h.draining(),
        failure_domain: h.failure_domain().unwrap_or_default().to_owned(),
        storage_class: h.storage_class(),
        replication_factor: h.replication_factor(),
        capacity_ranges: h.capacity_ranges(),
        hosted_ranges: h.hosted_ranges(),
        supports_managed_failover: h.supports_managed_failover(),
        ranges,
    })
}

fn encode_pm_request_body<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    req: &PmRequest,
) -> (fb::PmRequestBody, WIPOffset<flatbuffers::UnionWIPOffset>) {
    match req {
        PmRequest::Directory { cluster } => {
            let cluster = fbb.create_string(cluster);
            let r = fb::ReqDirectory::create(
                fbb,
                &fb::ReqDirectoryArgs {
                    cluster: Some(cluster),
                },
            );
            (fb::PmRequestBody::ReqDirectory, r.as_union_value())
        }
        PmRequest::Publish { cluster, command } => {
            let cluster = fbb.create_string(cluster);
            let command = encode_command(fbb, command);
            let r = fb::ReqPublish::create(
                fbb,
                &fb::ReqPublishArgs {
                    cluster: Some(cluster),
                    command: Some(command),
                },
            );
            (fb::PmRequestBody::ReqPublish, r.as_union_value())
        }
        PmRequest::Heartbeat { cluster, report } => {
            let cluster = fbb.create_string(cluster);
            let report = encode_ps_heartbeat(fbb, report);
            let r = fb::ReqHeartbeat::create(
                fbb,
                &fb::ReqHeartbeatArgs {
                    cluster: Some(cluster),
                    report: Some(report),
                },
            );
            (fb::PmRequestBody::ReqHeartbeat, r.as_union_value())
        }
        PmRequest::View => {
            let r = fb::ReqView::create(fbb, &fb::ReqViewArgs {});
            (fb::PmRequestBody::ReqView, r.as_union_value())
        }
        PmRequest::Map => {
            let r = fb::ReqMap::create(fbb, &fb::ReqMapArgs {});
            (fb::PmRequestBody::ReqMap, r.as_union_value())
        }
        PmRequest::Execute(command) => {
            let command = encode_command(fbb, command);
            let r = fb::ReqExecute::create(
                fbb,
                &fb::ReqExecuteArgs {
                    command: Some(command),
                },
            );
            (fb::PmRequestBody::ReqExecute, r.as_union_value())
        }
    }
}

fn decode_pm_request_body(
    req_type: fb::PmRequestBody,
    as_dir: Option<fb::ReqDirectory<'_>>,
    as_pub: Option<fb::ReqPublish<'_>>,
    as_exec: Option<fb::ReqExecute<'_>>,
    as_hb: Option<fb::ReqHeartbeat<'_>>,
) -> Result<PmRequest> {
    match req_type {
        fb::PmRequestBody::ReqDirectory => {
            let r = as_dir.ok_or_else(|| invalid("missing ReqDirectory"))?;
            Ok(PmRequest::Directory {
                cluster: r
                    .cluster()
                    .ok_or_else(|| invalid("missing ReqDirectory.cluster"))?
                    .to_owned(),
            })
        }
        fb::PmRequestBody::ReqPublish => {
            let r = as_pub.ok_or_else(|| invalid("missing ReqPublish"))?;
            Ok(PmRequest::Publish {
                cluster: r
                    .cluster()
                    .ok_or_else(|| invalid("missing ReqPublish.cluster"))?
                    .to_owned(),
                command: decode_command(
                    r.command()
                        .ok_or_else(|| invalid("missing ReqPublish.command"))?,
                )?,
            })
        }
        fb::PmRequestBody::ReqHeartbeat => {
            let r = as_hb.ok_or_else(|| invalid("missing ReqHeartbeat"))?;
            Ok(PmRequest::Heartbeat {
                cluster: r
                    .cluster()
                    .ok_or_else(|| invalid("missing ReqHeartbeat.cluster"))?
                    .to_owned(),
                report: decode_ps_heartbeat(
                    r.report()
                        .ok_or_else(|| invalid("missing ReqHeartbeat.report"))?,
                )?,
            })
        }
        fb::PmRequestBody::ReqView => Ok(PmRequest::View),
        fb::PmRequestBody::ReqMap => Ok(PmRequest::Map),
        fb::PmRequestBody::ReqExecute => {
            let r = as_exec.ok_or_else(|| invalid("missing ReqExecute"))?;
            Ok(PmRequest::Execute(decode_command(
                r.command()
                    .ok_or_else(|| invalid("missing ReqExecute.command"))?,
            )?))
        }
        _ => Err(invalid("unknown PmRequestBody")),
    }
}

fn encode_pm_reply_table<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    reply: &PmReply,
) -> WIPOffset<fb::PmControlReply<'a>> {
    let (reply_type, body) = match reply {
        PmReply::Directory(d) => {
            let directory = encode_directory(fbb, d);
            let r = fb::ReplyDirectory::create(
                fbb,
                &fb::ReplyDirectoryArgs {
                    directory: Some(directory),
                },
            );
            (fb::PmReplyBody::ReplyDirectory, r.as_union_value())
        }
        PmReply::View(v) => {
            let view = encode_view(fbb, v);
            let r = fb::ReplyView::create(fbb, &fb::ReplyViewArgs { view: Some(view) });
            (fb::PmReplyBody::ReplyView, r.as_union_value())
        }
        PmReply::Map(m) => {
            let map = encode_map(fbb, m);
            let r = fb::ReplyMap::create(fbb, &fb::ReplyMapArgs { map: Some(map) });
            (fb::PmReplyBody::ReplyMap, r.as_union_value())
        }
        PmReply::Outcome(o) => {
            let outcome = encode_outcome(fbb, o);
            let r = fb::ReplyOutcome::create(
                fbb,
                &fb::ReplyOutcomeArgs {
                    outcome: Some(outcome),
                },
            );
            (fb::PmReplyBody::ReplyOutcome, r.as_union_value())
        }
        PmReply::HeartbeatAck { term } => {
            let r = fb::ReplyHeartbeatAck::create(fbb, &fb::ReplyHeartbeatAckArgs { term: *term });
            (fb::PmReplyBody::ReplyHeartbeatAck, r.as_union_value())
        }
        PmReply::Unavailable => {
            let r = fb::ReplyUnavailable::create(fbb, &fb::ReplyUnavailableArgs {});
            (fb::PmReplyBody::ReplyUnavailable, r.as_union_value())
        }
    };
    fb::PmControlReply::create(
        fbb,
        &fb::PmControlReplyArgs {
            reply_type,
            reply: Some(body),
        },
    )
}

fn decode_pm_reply_table(reply: fb::PmControlReply<'_>) -> Result<PmReply> {
    match reply.reply_type() {
        fb::PmReplyBody::ReplyDirectory => {
            let r = reply
                .reply_as_reply_directory()
                .ok_or_else(|| invalid("missing ReplyDirectory"))?;
            Ok(PmReply::Directory(decode_directory(
                r.directory()
                    .ok_or_else(|| invalid("missing ReplyDirectory.directory"))?,
            )?))
        }
        fb::PmReplyBody::ReplyView => {
            let r = reply
                .reply_as_reply_view()
                .ok_or_else(|| invalid("missing ReplyView"))?;
            Ok(PmReply::View(decode_view(
                r.view().ok_or_else(|| invalid("missing ReplyView.view"))?,
            )?))
        }
        fb::PmReplyBody::ReplyMap => {
            let r = reply
                .reply_as_reply_map()
                .ok_or_else(|| invalid("missing ReplyMap"))?;
            Ok(PmReply::Map(decode_map(
                r.map().ok_or_else(|| invalid("missing ReplyMap.map"))?,
            )?))
        }
        fb::PmReplyBody::ReplyOutcome => {
            let r = reply
                .reply_as_reply_outcome()
                .ok_or_else(|| invalid("missing ReplyOutcome"))?;
            Ok(PmReply::Outcome(decode_outcome(r.outcome().ok_or_else(
                || invalid("missing ReplyOutcome.outcome"),
            )?)?))
        }
        fb::PmReplyBody::ReplyHeartbeatAck => {
            let r = reply
                .reply_as_reply_heartbeat_ack()
                .ok_or_else(|| invalid("missing ReplyHeartbeatAck"))?;
            Ok(PmReply::HeartbeatAck { term: r.term() })
        }
        fb::PmReplyBody::ReplyUnavailable => Ok(PmReply::Unavailable),
        _ => Err(invalid("unknown PmControlReply.reply_type")),
    }
}

pub fn encode_control_request(req: &PmControlRequest) -> Vec<u8> {
    let mut fbb = FlatBufferBuilder::with_capacity(256);
    let (request_type, request) = encode_pm_request_body(&mut fbb, &req.request);
    let root = fb::PmControlRequest::create(
        &mut fbb,
        &fb::PmControlRequestArgs {
            has_deadline: req.deadline_ms.is_some(),
            deadline_ms: req.deadline_ms.unwrap_or(0),
            request_type,
            request: Some(request),
        },
    );
    fbb.finish(root, Some("LPKV"));
    fbb.finished_data().to_vec()
}

pub fn decode_control_request(buf: &[u8]) -> Result<PmControlRequest> {
    let req = flatbuffers::root::<fb::PmControlRequest<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PmControlRequest"))?;
    let request = decode_pm_request_body(
        req.request_type(),
        req.request_as_req_directory(),
        req.request_as_req_publish(),
        req.request_as_req_execute(),
        req.request_as_req_heartbeat(),
    )?;
    Ok(PmControlRequest {
        deadline_ms: req.has_deadline().then(|| req.deadline_ms()),
        request,
    })
}

pub fn encode_control_reply(reply: &PmReply) -> Vec<u8> {
    let mut fbb = FlatBufferBuilder::with_capacity(256);
    let root = encode_pm_reply_table(&mut fbb, reply);
    fbb.finish(root, Some("LPKV"));
    fbb.finished_data().to_vec()
}

pub fn decode_control_reply(buf: &[u8]) -> Result<PmReply> {
    let reply = flatbuffers::root::<fb::PmControlReply<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PmControlReply"))?;
    decode_pm_reply_table(reply)
}

pub fn encode_forward(fwd: &PmForward) -> Vec<u8> {
    let mut fbb = FlatBufferBuilder::with_capacity(256);
    let cluster = fbb.create_string(&fwd.cluster);
    let (request_type, request) = encode_pm_request_body(&mut fbb, &fwd.request);
    let root = fb::PmForward::create(
        &mut fbb,
        &fb::PmForwardArgs {
            cluster: Some(cluster),
            target: fwd.target,
            hop: fwd.hop,
            deadline_ms: fwd.deadline_ms,
            request_type,
            request: Some(request),
        },
    );
    fbb.finish(root, Some("LPKV"));
    fbb.finished_data().to_vec()
}

pub fn decode_forward(buf: &[u8]) -> Result<PmForward> {
    let fwd = flatbuffers::root::<fb::PmForward<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PmForward"))?;
    let request = decode_pm_request_body(
        fwd.request_type(),
        fwd.request_as_req_directory(),
        fwd.request_as_req_publish(),
        fwd.request_as_req_execute(),
        fwd.request_as_req_heartbeat(),
    )?;
    Ok(PmForward {
        cluster: fwd
            .cluster()
            .ok_or_else(|| invalid("missing PmForward.cluster"))?
            .to_owned(),
        target: fwd.target(),
        hop: fwd.hop(),
        deadline_ms: fwd.deadline_ms(),
        request,
    })
}

pub fn encode_answer(answer: &PmAnswer) -> Vec<u8> {
    let mut fbb = FlatBufferBuilder::with_capacity(256);
    let (kind, reply, hint) = match answer {
        PmAnswer::Done(r) => {
            let reply = encode_pm_reply_table(&mut fbb, r);
            (fb::PmAnswerKind::Done, Some(reply), None)
        }
        PmAnswer::Hint(peer) => {
            let addr = fbb.create_string(&peer.addr);
            let hint = fb::PmPeer::create(
                &mut fbb,
                &fb::PmPeerArgs {
                    id: peer.id,
                    addr: Some(addr),
                },
            );
            (fb::PmAnswerKind::Hint, None, Some(hint))
        }
        PmAnswer::Unavailable => (fb::PmAnswerKind::Unavailable, None, None),
    };
    let root = fb::PmAnswer::create(&mut fbb, &fb::PmAnswerArgs { kind, reply, hint });
    fbb.finish(root, Some("LPKV"));
    fbb.finished_data().to_vec()
}

pub fn decode_answer(buf: &[u8]) -> Result<PmAnswer> {
    let ans = flatbuffers::root::<fb::PmAnswer<'_>>(buf)
        .map_err(|_| invalid("invalid FlatBuffers PmAnswer"))?;
    match ans.kind() {
        fb::PmAnswerKind::Done => {
            let reply = decode_pm_reply_table(
                ans.reply()
                    .ok_or_else(|| invalid("missing PmAnswer.reply"))?,
            )?;
            Ok(PmAnswer::Done(Box::new(reply)))
        }
        fb::PmAnswerKind::Hint => {
            let h = ans.hint().ok_or_else(|| invalid("missing PmAnswer.hint"))?;
            Ok(PmAnswer::Hint(PmPeer {
                id: h.id(),
                addr: h
                    .addr()
                    .ok_or_else(|| invalid("missing PmPeer.addr"))?
                    .to_owned(),
            }))
        }
        fb::PmAnswerKind::Unavailable => Ok(PmAnswer::Unavailable),
        _ => Err(invalid("unknown PmAnswerKind")),
    }
}
