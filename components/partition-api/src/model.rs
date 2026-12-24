use crate::{Result, invalid};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_COMPONENT_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TableId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionId(pub u64);

/// A table-local routing boundary, independent of the physical placement of the table.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionKey {
    pub namespace: u16,
    pub key: Bytes,
}

impl PartitionKey {
    pub fn new(namespace: u16, key: impl Into<Bytes>) -> Self {
        Self {
            namespace,
            key: key.into(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.key.len() > MAX_COMPONENT_BYTES {
            return Err(invalid("oversized partition key"));
        }
        Ok(())
    }
}

/// The atomic group is (table, partition). Row bytes include the adapter's row kind.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Key {
    pub table: TableId,
    pub partition: PartitionKey,
    pub row: Bytes,
}

impl Key {
    pub fn new(
        table: TableId,
        namespace: u16,
        partition: impl Into<Bytes>,
        row: impl Into<Bytes>,
    ) -> Self {
        Self {
            table,
            partition: PartitionKey::new(namespace, partition),
            row: row.into(),
        }
    }

    pub fn same_group(&self, other: &Self) -> bool {
        self.table == other.table && self.partition == other.partition
    }
}

/// Immutable range identity. None denotes an open end, not an empty key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangePartition {
    pub id: PartitionId,
    pub table: TableId,
    pub lower: Option<PartitionKey>,
    pub upper: Option<PartitionKey>,
}

impl RangePartition {
    pub fn validate(&self) -> Result<()> {
        for bound in self.lower.iter().chain(&self.upper) {
            bound.validate()?;
        }
        if self.upper.as_ref().is_some_and(|hi| {
            (hi.namespace == 0 && hi.key.is_empty())
                || self.lower.as_ref().is_some_and(|lo| lo >= hi)
        }) {
            return Err(invalid("empty or reversed partition range"));
        }
        Ok(())
    }

    pub fn check(&self, key: &Key) -> Result<()> {
        if key.table != self.table
            || self.lower.as_ref().is_some_and(|lo| &key.partition < lo)
            || self.upper.as_ref().is_some_and(|hi| &key.partition >= hi)
        {
            return crate::WrongPartitionSnafu { partition: self.id }.fail();
        }
        Ok(())
    }
}

/// Routing identity, not a lease. A move changes the owner and epoch, not the binding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assignment {
    pub range: RangePartition,
    pub generation: Uuid,
    pub server_id: u64,
    pub incarnation: Uuid,
    pub epoch: u64,
}
