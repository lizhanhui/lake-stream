//! Validate desired tables and propose one missing layout per leader tick.
use std::collections::BTreeSet;

use common::config::{
    MAX_REPLICATION_FACTOR, PartitionBound, PartitionManagerConfig, PartitionTableConfig,
    PartitionWalClass,
};
use partition_api::control::GRANT;
use partition_api::{PartitionId, PartitionKey, RangePartition, TableId};
use url::Url;
use uuid::Uuid;

use crate::{Change, InvalidConfigSnafu, PartitionMap, PartitionSpec, Result, TableProfile};

fn ranges(table: &PartitionTableConfig) -> impl Iterator<Item = RangePartition> {
    let key = |bound: &PartitionBound| PartitionKey::new(bound.namespace, bound.key.clone());
    table.ranges.iter().map(move |range| RangePartition {
        table: TableId(table.id),
        id: PartitionId(range.id),
        lower: range.lower.as_ref().map(key),
        upper: range.upper.as_ref().map(key),
    })
}

pub(crate) fn validate(config: &mut PartitionManagerConfig) -> Result<()> {
    if !config.tables.is_empty() && !config.failover.enabled {
        return InvalidConfigSnafu {
            message: "managed layouts require failover.enabled",
        }
        .fail();
    }
    if !config.tables.is_empty()
        && u128::from(config.failover.grant_expiry_wait_ms) <= GRANT.as_millis()
    {
        return InvalidConfigSnafu {
            message: format!(
                "managed layouts require grant_expiry_wait_ms above {} ms for clock drift",
                GRANT.as_millis()
            ),
        }
        .fail();
    }
    let mut tables = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut bases = BTreeSet::new();
    for table in &mut config.tables {
        let invalid = |reason: &str| {
            InvalidConfigSnafu {
                message: format!("invalid layout for table {}: {reason}", table.id),
            }
            .build()
        };
        if table.id == 0 || !tables.insert(table.id) {
            return Err(invalid("table IDs must be unique and nonzero"));
        }
        if !(1..=MAX_REPLICATION_FACTOR).contains(&usize::from(table.replication_factor)) {
            return Err(invalid(&format!(
                "replication factor must be in 1..={MAX_REPLICATION_FACTOR}"
            )));
        }
        let bm = &config.broker_metadata;
        if table.id == bm.mqtt_routes_table_id || table.id == bm.kafka_group_payloads_table_id {
            if !matches!(table.storage_class, PartitionWalClass::JournalS3) {
                return Err(invalid(
                    "PS-KV broker offload tables require storage_class = journal_s3",
                ));
            }
            if bm.offload_dev_rf == 0 {
                if table.replication_factor < 3 {
                    return Err(invalid(
                        "production PS-KV broker offload tables require replication_factor >= 3 (set broker_metadata.offload_dev_rf = 1|2 only in isolated dev/test)",
                    ));
                }
            } else if table.replication_factor != bm.offload_dev_rf {
                return Err(invalid(
                    "offload table replication_factor must match broker_metadata.offload_dev_rf exactly",
                ));
            }
        }
        if table.ranges.is_empty() {
            return Err(invalid("expected at least one range"));
        }
        let base = Url::parse(&table.base_url).map_err(|_| invalid("invalid base_url"))?;
        if !matches!(base.scheme(), "file" | "s3" | "gs" | "az")
            || (base.scheme() != "file" && base.host_str().is_none())
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
            || base.cannot_be_a_base()
            || (base.scheme() == "file" && base.path() == "/")
        {
            return Err(invalid(
                "use a durable prefix without credentials, query or fragment",
            ));
        }
        table.base_url = base.as_str().trim_end_matches('/').to_owned();
        if !bases.insert(table.base_url.clone()) {
            return Err(invalid("reuse of a storage base URL"));
        }
        let mut next = None;
        for (index, range) in ranges(table).enumerate() {
            if range.id.0 == 0 || !ids.insert(range.id.0) {
                return Err(invalid("range IDs must be globally unique and nonzero"));
            }
            if range.validate().is_err()
                || range.lower != next
                || range.upper.is_none() != (index + 1 == table.ranges.len())
            {
                return Err(invalid(
                    "expected ordered full coverage without gaps or overlaps",
                ));
            }
            next = range.upper;
        }
    }
    Ok(())
}

fn profile(table: &PartitionTableConfig) -> TableProfile {
    TableProfile {
        storage_class: match table.storage_class {
            PartitionWalClass::S3 => 1,
            PartitionWalClass::JournalS3 => 2,
        },
        replication_factor: table.replication_factor,
    }
}

fn binding(table: &PartitionTableConfig, range: PartitionId, generation: Uuid) -> String {
    format!("{}/{}/{generation}", table.base_url, range.0)
}

/// Check every committed layout before proposing anything, even when the first
/// configured table is new. Never replace a generation after a lost reply.
pub(crate) fn reconcile(
    tables: &[PartitionTableConfig],
    map: &PartitionMap,
) -> Result<Option<Change>> {
    let conflict = |id| {
        InvalidConfigSnafu {
            message: format!(
                "managed layout conflict for table {id}; restore the committed configuration"
            ),
        }
        .build()
    };
    if let Some(id) = map
        .profiles
        .keys()
        .find(|id| !tables.iter().any(|t| t.id == **id))
    {
        return Err(conflict(*id));
    }
    let mut missing = None;
    for table in tables {
        let Some(specs) = map.tables.get(&table.id) else {
            if table
                .ranges
                .iter()
                .any(|r| map.tables.values().flatten().any(|s| s.range.id.0 == r.id))
            {
                return Err(conflict(table.id));
            }
            missing.get_or_insert(table);
            continue;
        };
        if map.profiles.get(&table.id) != Some(&profile(table))
            || specs.len() != table.ranges.len()
            || specs.iter().zip(ranges(table)).any(|(spec, range)| {
                !spec.managed_failover
                    || spec.range != range
                    || spec.binding != binding(table, range.id, spec.generation)
            })
        {
            return Err(conflict(table.id));
        }
    }
    Ok(missing.map(|table| {
        let partitions = ranges(table)
            .map(|range| {
                let generation = Uuid::new_v4();
                PartitionSpec {
                    binding: binding(table, range.id, generation),
                    range,
                    generation,
                    managed_failover: true,
                }
            })
            .collect();
        Change::BootstrapManaged {
            table: TableId(table.id),
            partitions,
            profile: profile(table),
        }
    }))
}
