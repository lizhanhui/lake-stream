//! Production TiKV [`KvStore`] backend built on `tikv-client`'s transactional API.
//!
//! Uses `TransactionClient` exclusively (never mixing `RawClient` and `TransactionClient` on the
//! same keyspace) with 1PC optimization for single-batch writes and optimistic MVCC transactions
//! for session takeover, QoS 2 deduplication, and Will firing.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tikv_client::{
    BoundRange, Config, Error as TikvError, Key, Transaction, TransactionClient, TransactionOptions,
};

use crate::{
    BackendSnafu, ConflictSnafu, InvalidArgumentSnafu, KvError, KvPair, KvStore, KvTransaction,
    KvWriteOp, prefix_end_key,
};

/// Connection and optional mTLS configuration for [`TikvStore`].
#[derive(Clone)]
pub struct TikvConfig {
    pub pd_endpoints: Vec<String>,
    pub timeout: Duration,
    pub ca_path: Option<PathBuf>,
    pub cert_path: Option<PathBuf>,
    pub key_path: Option<PathBuf>,
    pub keyspace: Option<String>,
}

impl Default for TikvConfig {
    fn default() -> Self {
        Self {
            pd_endpoints: vec!["127.0.0.1:2379".to_string()],
            timeout: Duration::from_secs(5),
            ca_path: None,
            cert_path: None,
            key_path: None,
            keyspace: None,
        }
    }
}

impl fmt::Debug for TikvConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TikvConfig")
            .field("pd_endpoints", &self.pd_endpoints)
            .field("timeout", &self.timeout)
            .field(
                "tls_enabled",
                &(self.ca_path.is_some() && self.cert_path.is_some() && self.key_path.is_some()),
            )
            .field("keyspace", &self.keyspace)
            .finish()
    }
}

/// Distributed ordered transactional [`KvStore`] backed by TiKV.
#[derive(Clone)]
pub struct TikvStore {
    client: Arc<TransactionClient>,
}

impl TikvStore {
    /// Connect to TiKV PD endpoints using [`TikvConfig`].
    pub async fn connect(cfg: &TikvConfig) -> Result<Self, KvError> {
        if cfg.pd_endpoints.is_empty() {
            return InvalidArgumentSnafu {
                message: "tikv_pd_endpoints cannot be empty",
            }
            .fail();
        }
        let mut client_cfg = Config::default().with_timeout(cfg.timeout);
        if let (Some(ca), Some(cert), Some(key)) = (&cfg.ca_path, &cfg.cert_path, &cfg.key_path) {
            client_cfg = client_cfg.with_security(ca, cert, key);
        }
        if let Some(ref ks) = cfg.keyspace
            && !ks.is_empty()
        {
            client_cfg = client_cfg.with_keyspace(ks);
        }
        let client = TransactionClient::new_with_config(cfg.pd_endpoints.clone(), client_cfg)
            .await
            .map_err(map_tikv_error)?;
        Ok(Self {
            client: Arc::new(client),
        })
    }
}

fn map_tikv_error(err: TikvError) -> KvError {
    match err {
        TikvError::DuplicateKeyInsertion
        | TikvError::ResolveLockError(_)
        | TikvError::KeyError(_)
        | TikvError::OnePcFailure => ConflictSnafu {
            message: err.to_string(),
        }
        .build(),
        other => BackendSnafu {
            message: other.to_string(),
        }
        .build(),
    }
}

fn build_bound_range(start_key: &[u8], end_key: &[u8]) -> BoundRange {
    let start: Key = start_key.to_vec().into();
    if end_key.is_empty() {
        (start..).into()
    } else {
        let end: Key = end_key.to_vec().into();
        (start..end).into()
    }
}

#[async_trait::async_trait]
impl KvStore for TikvStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        let ts = self
            .client
            .current_timestamp()
            .await
            .map_err(map_tikv_error)?;
        let mut snap = self
            .client
            .snapshot(ts, TransactionOptions::new_optimistic().read_only());
        let val = snap.get(key.to_vec()).await.map_err(map_tikv_error)?;
        Ok(val.map(Bytes::from))
    }

    async fn batch_get(&self, keys: &[Vec<u8>]) -> Result<Vec<KvPair>, KvError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let ts = self
            .client
            .current_timestamp()
            .await
            .map_err(map_tikv_error)?;
        let mut snap = self
            .client
            .snapshot(ts, TransactionOptions::new_optimistic().read_only());
        let iter = snap
            .batch_get(keys.iter().cloned())
            .await
            .map_err(map_tikv_error)?;
        Ok(iter
            .map(|pair| (Bytes::from(Vec::from(pair.0)), Bytes::from(pair.1)))
            .collect())
    }

    async fn scan_prefix(&self, prefix: &[u8], limit: u32) -> Result<Vec<KvPair>, KvError> {
        let end = prefix_end_key(prefix).unwrap_or_default();
        self.scan_range(prefix, &end, limit).await
    }

    async fn scan_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: u32,
    ) -> Result<Vec<KvPair>, KvError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let ts = self
            .client
            .current_timestamp()
            .await
            .map_err(map_tikv_error)?;
        let mut snap = self
            .client
            .snapshot(ts, TransactionOptions::new_optimistic().read_only());
        let range = build_bound_range(start_key, end_key);
        let iter = snap.scan(range, limit).await.map_err(map_tikv_error)?;
        Ok(iter
            .map(|pair| (Bytes::from(Vec::from(pair.0)), Bytes::from(pair.1)))
            .collect())
    }

    async fn put(&self, key: Vec<u8>, value: Bytes) -> Result<(), KvError> {
        self.write_batch(vec![KvWriteOp::Put { key, value }]).await
    }

    async fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.write_batch(vec![KvWriteOp::Delete { key: key.to_vec() }])
            .await
    }

    async fn write_batch(&self, ops: Vec<KvWriteOp>) -> Result<(), KvError> {
        if ops.is_empty() {
            return Ok(());
        }
        let opts = TransactionOptions::new_optimistic().try_one_pc();
        let mut txn = self
            .client
            .begin_with_options(opts)
            .await
            .map_err(map_tikv_error)?;
        for op in ops {
            match op {
                KvWriteOp::Put { key, value } => {
                    txn.put(key, value.to_vec()).await.map_err(map_tikv_error)?;
                }
                KvWriteOp::Delete { key } => {
                    txn.delete(key).await.map_err(map_tikv_error)?;
                }
            }
        }
        txn.commit().await.map_err(map_tikv_error)?;
        Ok(())
    }

    async fn begin_txn(&self) -> Result<Box<dyn KvTransaction>, KvError> {
        let txn = self
            .client
            .begin_optimistic()
            .await
            .map_err(map_tikv_error)?;
        Ok(Box::new(TikvKvTxn { txn }))
    }
}

struct TikvKvTxn {
    txn: Transaction,
}

#[async_trait::async_trait]
impl KvTransaction for TikvKvTxn {
    async fn get(&mut self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        let val = self.txn.get(key.to_vec()).await.map_err(map_tikv_error)?;
        Ok(val.map(Bytes::from))
    }

    async fn scan_prefix(&mut self, prefix: &[u8], limit: u32) -> Result<Vec<KvPair>, KvError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let end = prefix_end_key(prefix).unwrap_or_default();
        let range = build_bound_range(prefix, &end);
        let iter = self.txn.scan(range, limit).await.map_err(map_tikv_error)?;
        Ok(iter
            .map(|pair| (Bytes::from(Vec::from(pair.0)), Bytes::from(pair.1)))
            .collect())
    }

    async fn put(&mut self, key: Vec<u8>, value: Bytes) -> Result<(), KvError> {
        self.txn
            .put(key, value.to_vec())
            .await
            .map_err(map_tikv_error)
    }

    async fn delete(&mut self, key: &[u8]) -> Result<(), KvError> {
        self.txn.delete(key.to_vec()).await.map_err(map_tikv_error)
    }

    async fn commit(mut self: Box<Self>) -> Result<(), KvError> {
        self.txn.commit().await.map_err(map_tikv_error)?;
        Ok(())
    }

    async fn rollback(mut self: Box<Self>) -> Result<(), KvError> {
        self.txn.rollback().await.map_err(map_tikv_error)
    }
}
