use bytes::Bytes;
use partition_client::{Key, PartitionKey, TableId};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(super) const DIRECTORY: u16 = 0x5350;

pub(super) fn prefix(cluster: &str, region: &str) -> Vec<u8> {
    let mut p = vec![1];
    for part in [cluster, region] {
        p.extend_from_slice(&(part.len() as u16).to_be_bytes());
        p.extend_from_slice(part.as_bytes());
    }
    p
}

#[derive(Clone)]
pub(super) struct Group {
    pub table: TableId,
    pub partition: PartitionKey,
}
impl Group {
    pub fn directory(table: TableId, prefix: &[u8], account: &str) -> Self {
        Self {
            table,
            partition: PartitionKey::new(DIRECTORY, [prefix, account.as_bytes()].concat()),
        }
    }
    pub fn queue(&self, id: Uuid) -> Self {
        let full = [self.partition.key.as_ref(), id.as_bytes(), &[0]].concat();
        let hash = Sha256::digest(&full);
        Self {
            table: self.table,
            partition: PartitionKey::new(0x5351, [&hash[..2], &full].concat()),
        }
    }
    pub fn key(&self, row: impl AsRef<[u8]>) -> Key {
        Key {
            table: self.table,
            partition: self.partition.clone(),
            row: Bytes::copy_from_slice(row.as_ref()),
        }
    }
}

pub(super) fn successor(p: &[u8]) -> Bytes {
    let i = p
        .iter()
        .rposition(|b| *b != 255)
        .expect("prefix starts with a row tag");
    let mut end = p[..=i].to_vec();
    end[i] += 1;
    end.into()
}

pub(super) fn generation(g: u64) -> Vec<u8> {
    [b"g".as_slice(), &g.to_be_bytes()].concat()
}
pub(super) fn row(g: u64, tag: u8) -> Vec<u8> {
    let mut p = generation(g);
    p.push(tag);
    p
}
