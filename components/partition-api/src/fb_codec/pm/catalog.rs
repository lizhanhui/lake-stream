use std::collections::BTreeMap;

use flatbuffers::{FlatBufferBuilder, WIPOffset};
use uuid::Uuid;

use super::fields::{
    decode_profile, decode_recovery, decode_server, decode_specs, decode_wal_fence, encode_profile,
    encode_recovery, encode_server, encode_specs, encode_wal_fence,
};
use crate::control::{
    CatalogSnapshot, ControlView, Directory, Exclusion, PartitionMap, Pending, Receipt, Transfer,
    TransferKind,
};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{
    decode_assignment, decode_opt_uuid, decode_uuid, encode_assignment, encode_uuid,
};
use crate::{Result, invalid};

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

pub(super) fn encode_map<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    map: &PartitionMap,
) -> WIPOffset<fb::PartitionMap<'a>> {
    let table_offsets: Vec<_> = map
        .tables
        .iter()
        .map(|(&table_id, specs)| {
            let partitions = encode_specs(fbb, specs);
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

    let profile_offsets: Vec<_> = map
        .profiles
        .iter()
        .map(|(&table_id, &profile)| {
            let profile = encode_profile(fbb, profile);
            let args = fb::TableProfileEntryArgs {
                table_id,
                profile: Some(profile),
            };
            fb::TableProfileEntry::create(fbb, &args)
        })
        .collect();
    let profiles = fbb.create_vector(&profile_offsets);

    let server_offsets: Vec<_> = map
        .servers
        .values()
        .map(|s| encode_server(fbb, s))
        .collect();
    let servers = fbb.create_vector(&server_offsets);

    let enrolled_offsets: Vec<_> = map
        .enrolled
        .iter()
        .map(|(&server_id, session)| {
            let args = fb::EnrolledEntryArgs {
                server_id,
                session: Some(encode_uuid(fbb, session)),
            };
            fb::EnrolledEntry::create(fbb, &args)
        })
        .collect();
    let enrolled = fbb.create_vector(&enrolled_offsets);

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

    let args = fb::PartitionMapArgs {
        revision: map.revision,
        tables: Some(tables),
        servers: Some(servers),
        enrolled: Some(enrolled),
        routes: Some(routes),
        profiles: Some(profiles),
    };
    fb::PartitionMap::create(fbb, &args)
}

pub(super) fn decode_map(m: fb::PartitionMap<'_>) -> Result<PartitionMap> {
    let mut tables = BTreeMap::new();
    if let Some(entries) = m.tables() {
        for entry in entries {
            let specs = decode_specs(entry.partitions())?;
            tables.insert(entry.table_id(), specs);
        }
    }
    let mut profiles = BTreeMap::new();
    if let Some(entries) = m.profiles() {
        for entry in entries {
            let table_id = entry.table_id();
            if !tables.contains_key(&table_id) {
                return Err(invalid("TableProfile references an unknown table"));
            }
            let profile = decode_profile(table_id, entry.profile())?;
            if profiles.insert(table_id, profile).is_some() {
                return Err(invalid("duplicate TableProfile for table"));
            }
        }
    }
    let mut servers = BTreeMap::new();
    if let Some(entries) = m.servers() {
        for s in entries {
            let server = decode_server(s)?;
            servers.insert(server.id, server);
        }
    }
    let mut enrolled = BTreeMap::new();
    if let Some(entries) = m.enrolled() {
        for entry in entries {
            let id = entry.server_id();
            let session = decode_uuid(entry.session())?;
            if id == 0 || !servers.contains_key(&id) || session.is_nil() {
                return Err(invalid("invalid enrolled server or session"));
            }
            if enrolled.insert(id, session).is_some() {
                return Err(invalid("duplicate enrollment for server"));
            }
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
        profiles,
        servers,
        enrolled,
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

pub(super) fn encode_directory<'a>(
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
            heartbeat_timeout_ms: d.heartbeat_timeout_ms,
            map: Some(map),
            pending: Some(pending),
            sessions: Some(sessions),
            transfers: Some(transfers),
            writer_tokens: Some(writer_tokens),
            recovery_floors: Some(recovery_floors),
        },
    )
}

pub(super) fn decode_directory(d: fb::Directory<'_>) -> Result<Directory> {
    let map = decode_map(d.map().ok_or_else(|| invalid("missing Directory.map"))?)?;
    let (pending, sessions, transfers) =
        decode_catalog_maps(d.pending(), d.sessions(), d.transfers())?;
    let writer_tokens = decode_u64_pairs(d.writer_tokens());
    let recovery_floors = decode_u64_pairs(d.recovery_floors());
    Ok(Directory {
        term: d.term(),
        heartbeat_timeout_ms: d.heartbeat_timeout_ms(),
        map,
        pending,
        sessions,
        transfers,
        writer_tokens,
        recovery_floors,
    })
}

pub(super) fn encode_view<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    v: &ControlView,
) -> WIPOffset<fb::PmView<'a>> {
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
        .map(|(req_id, receipt)| {
            let request_id = encode_uuid(fbb, req_id);
            let digest = fbb.create_vector(&receipt.digest);
            fb::ReceiptEntry::create(
                fbb,
                &fb::ReceiptEntryArgs {
                    request_id: Some(request_id),
                    digest: Some(digest),
                    revision: receipt.revision,
                    partition_id: receipt.partition_id,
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
            pruned_through: v.catalog.pruned_through,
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

pub(super) fn decode_view(v: fb::PmView<'_>) -> Result<ControlView> {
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
            let receipt = Receipt {
                digest,
                revision: e.revision(),
                partition_id: e.partition_id(),
            };
            receipts.insert(id, receipt);
        }
    }
    Ok(ControlView {
        term: v.term(),
        catalog: CatalogSnapshot {
            pruned_through: c.pruned_through(),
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
