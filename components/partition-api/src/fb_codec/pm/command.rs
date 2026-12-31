use flatbuffers::{FlatBufferBuilder, WIPOffset};

use super::fields::{
    decode_enrollment, decode_profile, decode_recovery, decode_server, decode_specs,
    decode_wal_fence, encode_enrollment, encode_profile, encode_recovery, encode_server,
    encode_specs, encode_wal_fence,
};
use crate::control::{Change, Command};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_uuid, encode_uuid};
use crate::{PartitionId, Result, TableId, invalid};

pub(super) fn encode_command<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    cmd: &Command,
) -> WIPOffset<fb::PmCommand<'a>> {
    let request = encode_uuid(fbb, &cmd.request);
    let (change_type, change) = match &cmd.change {
        Change::Bootstrap { table, partitions } => {
            let partitions = encode_specs(fbb, partitions);
            let c = fb::ChangeBootstrap::create(
                fbb,
                &fb::ChangeBootstrapArgs {
                    table_id: table.0,
                    partitions: Some(partitions),
                },
            );
            (fb::ChangeSpec::ChangeBootstrap, c.as_union_value())
        }
        Change::BootstrapManaged {
            table,
            partitions,
            profile,
        } => {
            let partitions = encode_specs(fbb, partitions);
            let profile = encode_profile(fbb, *profile);
            let args = fb::ChangeBootstrapManagedArgs {
                table_id: table.0,
                partitions: Some(partitions),
                profile: Some(profile),
            };
            let c = fb::ChangeBootstrapManaged::create(fbb, &args);
            (fb::ChangeSpec::ChangeBootstrapManaged, c.as_union_value())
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
        Change::Enroll { boot, prune } => {
            let prune = fbb.create_vector(prune);
            let boot = encode_enrollment(fbb, boot);
            let c = fb::ChangeEnroll::create(
                fbb,
                &fb::ChangeEnrollArgs {
                    boot: Some(boot),
                    prune: Some(prune),
                },
            );
            (fb::ChangeSpec::ChangeEnroll, c.as_union_value())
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

pub(super) fn decode_command(cmd: fb::PmCommand<'_>) -> Result<Command> {
    let request = decode_uuid(cmd.request())?;
    let change = match cmd.change_type() {
        fb::ChangeSpec::ChangeBootstrap => {
            let c = cmd
                .change_as_change_bootstrap()
                .ok_or_else(|| invalid("missing ChangeBootstrap"))?;
            let partitions = decode_specs(c.partitions())?;
            Change::Bootstrap {
                table: TableId(c.table_id()),
                partitions,
            }
        }
        fb::ChangeSpec::ChangeBootstrapManaged => {
            let c = cmd
                .change_as_change_bootstrap_managed()
                .ok_or_else(|| invalid("missing ChangeBootstrapManaged"))?;
            Change::BootstrapManaged {
                table: TableId(c.table_id()),
                partitions: decode_specs(c.partitions())?,
                profile: decode_profile(c.table_id(), c.profile())?,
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
        fb::ChangeSpec::ChangeEnroll => {
            let c = cmd
                .change_as_change_enroll()
                .ok_or_else(|| invalid("missing ChangeEnroll"))?;
            Change::Enroll {
                boot: decode_enrollment(c.boot())?,
                prune: c
                    .prune()
                    .map(|ids| ids.iter().collect())
                    .unwrap_or_default(),
            }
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
