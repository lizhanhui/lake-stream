use std::{fs, path::Path, sync::Arc};

use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCacheBuilder, PsyncIoEngineConfig,
};
use slatedb_wal::slatedb::db_cache::{
    CachedEntry, DbCache, SplitCache,
    foyer::{FoyerCache, FoyerCacheOptions},
    foyer_hybrid::FoyerHybridCache,
};

use super::{Result, SlateDbConfig, storage_error};

/// Choose a Foyer block-engine region size appropriate for the configured SSD cache capacity.
///
/// Foyer requires `capacity >= 4 * block_size` (and `block_size` aligned to 4 KiB).
pub(crate) fn disk_block_size(disk_cache_bytes: usize) -> usize {
    const KIB: usize = 1024;
    const MIB: usize = 1024 * KIB;
    if disk_cache_bytes >= 256 * MIB {
        16 * MIB
    } else if disk_cache_bytes >= 64 * MIB {
        4 * MIB
    } else {
        64 * KIB
    }
}

/// Build an in-memory Foyer `SplitCache` (separate RAM budgets for data blocks vs metadata).
///
/// Both `FoyerCache` tiers provide native single-flight `get_or_fetch` deduplication.
pub(crate) fn build_memory_cache(
    block_cache_bytes: usize,
    meta_cache_bytes: usize,
) -> Arc<dyn DbCache> {
    let block_opts = FoyerCacheOptions {
        max_capacity: block_cache_bytes as u64,
        ..Default::default()
    };
    let meta_opts = FoyerCacheOptions {
        max_capacity: meta_cache_bytes as u64,
        ..Default::default()
    };
    let block_cache: Arc<dyn DbCache> = Arc::new(FoyerCache::new_with_opts(block_opts));
    let meta_cache: Arc<dyn DbCache> = Arc::new(FoyerCache::new_with_opts(meta_opts));
    Arc::new(
        SplitCache::new()
            .with_block_cache(Some(block_cache))
            .with_meta_cache(Some(meta_cache))
            .build(),
    )
}

/// Build a host-level Foyer `SplitCache` shared by all ranges hosted on a `PartitionServer`.
///
/// - `meta_cache` (`Index`, `Filters`, `SstStats`) always stays in RAM via `FoyerCache`.
/// - `block_cache` (`Data` blocks) uses `FoyerHybridCache` (RAM + local SSD via POSIX `pread`/`pwrite`)
///   when `cfg.cache_dir` is configured, or in-memory `FoyerCache` when `cfg.cache_dir` is `None`.
pub(crate) async fn build_host_cache(cfg: &SlateDbConfig) -> Result<Arc<dyn DbCache>> {
    cfg.validate()?;
    let Some(cache_dir) = cfg.cache_dir.as_deref() else {
        return Ok(build_memory_cache(
            cfg.block_cache_bytes,
            cfg.meta_cache_bytes,
        ));
    };
    build_hybrid_split_cache(
        Path::new(cache_dir),
        cfg.block_cache_bytes,
        cfg.meta_cache_bytes,
        cfg.disk_cache_bytes,
    )
    .await
}

async fn build_hybrid_split_cache(
    cache_dir: &Path,
    block_cache_bytes: usize,
    meta_cache_bytes: usize,
    disk_cache_bytes: usize,
) -> Result<Arc<dyn DbCache>> {
    fs::create_dir_all(cache_dir).map_err(storage_error)?;
    let device = FsDeviceBuilder::new(cache_dir)
        .with_capacity(disk_cache_bytes)
        .build()
        .map_err(storage_error)?;
    let block_size = disk_block_size(disk_cache_bytes);
    let engine = BlockEngineConfig::new(device).with_block_size(block_size);
    let hybrid = HybridCacheBuilder::new()
        .with_name("partition_server_blocks")
        .memory(block_cache_bytes)
        .with_weighter(|_, v: &CachedEntry| v.size())
        .storage()
        .with_io_engine_config(PsyncIoEngineConfig::new())
        .with_engine_config(engine)
        .build()
        .await
        .map_err(storage_error)?;

    let block_cache: Arc<dyn DbCache> = Arc::new(FoyerHybridCache::new_with_cache(hybrid));
    let meta_opts = FoyerCacheOptions {
        max_capacity: meta_cache_bytes as u64,
        ..Default::default()
    };
    let meta_cache: Arc<dyn DbCache> = Arc::new(FoyerCache::new_with_opts(meta_opts));
    Ok(Arc::new(
        SplitCache::new()
            .with_block_cache(Some(block_cache))
            .with_meta_cache(Some(meta_cache))
            .build(),
    ))
}

#[cfg(test)]
mod tests {
    use std::{
        fmt,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use async_trait::async_trait;
    use futures_util::stream::BoxStream;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, memory::InMemory,
        path::Path as ObjPath,
    };
    use slatedb_wal::slatedb::{
        BlockCachePolicy, Db, DbCacheManagerOps,
        config::{FlushOptions, FlushType, Settings, WriteOptions},
        db_cache::{CacheTarget, DbCache},
    };
    use tempfile::TempDir;

    use super::{build_host_cache, build_hybrid_split_cache, build_memory_cache, disk_block_size};
    use crate::SlateDbConfig;

    #[derive(Debug)]
    struct CountingObjectStore {
        inner: Arc<dyn ObjectStore>,
        compacted_sst_gets: AtomicUsize,
    }

    impl CountingObjectStore {
        fn new(inner: Arc<dyn ObjectStore>) -> Self {
            Self {
                inner,
                compacted_sst_gets: AtomicUsize::new(0),
            }
        }

        fn compacted_gets(&self) -> usize {
            self.compacted_sst_gets.load(Ordering::SeqCst)
        }
    }

    impl fmt::Display for CountingObjectStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "CountingObjectStore({})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for CountingObjectStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &ObjPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if location.as_ref().contains("/compacted/") {
                self.compacted_sst_gets.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&ObjPath>,
            offset: &ObjPath,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: RenameOptions,
        ) -> object_store::Result<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }

    fn test_settings() -> Settings {
        Settings {
            flush_interval: None,
            min_filter_keys: 64,
            ..Default::default()
        }
    }

    fn warm_policy() -> BlockCachePolicy {
        BlockCachePolicy::default().with_compaction_output_targets(&[
            CacheTarget::data::<&[u8], _>(..),
            CacheTarget::Index,
            CacheTarget::Filters,
        ])
    }

    async fn seed_db(db: &Db, count: usize) {
        let pad = vec![b'x'; 512];
        for i in 0..count {
            let key = format!("k{i:06}");
            let mut val = format!("v{i:06}").into_bytes();
            val.extend_from_slice(&pad);
            db.put_with_options(
                key.as_bytes(),
                &val,
                &Default::default(),
                &WriteOptions::default(),
            )
            .await
            .unwrap();
        }
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn memory_only_host_cache_builds_and_closes() {
        let cfg = SlateDbConfig::default();
        let cache = build_host_cache(&cfg).await.unwrap();
        cache.close().await.unwrap();

        let mem = build_memory_cache(16 * 1024 * 1024, 8 * 1024 * 1024);
        mem.close().await.unwrap();
        assert_eq!(disk_block_size(4 * 1024 * 1024), 64 * 1024);
        assert_eq!(disk_block_size(64 * 1024 * 1024), 4 * 1024 * 1024);
        assert_eq!(disk_block_size(4 * 1024 * 1024 * 1024), 16 * 1024 * 1024);
    }

    #[tokio::test]
    async fn hybrid_cache_serves_flushed_scope_and_reopened_data_blocks_from_disk() {
        let dir = TempDir::new().unwrap();
        let store = Arc::new(CountingObjectStore::new(Arc::new(InMemory::new())));
        let cache = build_hybrid_split_cache(
            dir.path(),
            8 * 1024 * 1024,
            4 * 1024 * 1024,
            16 * 1024 * 1024,
        )
        .await
        .unwrap();

        let db = Db::builder("range_1", store.clone())
            .with_settings(test_settings())
            .with_db_cache(cache.clone(), 1)
            .with_block_cache_policy(warm_policy())
            .build()
            .await
            .unwrap();
        seed_db(&db, 200).await;

        // Flush scope 1 from RAM to SSD; reading all keys must serve from SSD with 0 new SST GETs.
        db.flush_cache_to_disk().await.unwrap();
        let before_disk_reads = store.compacted_gets();
        for i in 0..200 {
            let key = format!("k{i:06}");
            assert!(db.get(key.as_bytes()).await.unwrap().is_some());
        }
        assert_eq!(
            store.compacted_gets(),
            before_disk_reads,
            "reads after flush_cache_to_disk must hit Foyer SSD tier without object-store GETs"
        );

        // Close DB and host cache (persisting RAM -> SSD), then reopen both with the same scope ID.
        db.close().await.unwrap();
        cache.close().await.unwrap();
        drop(cache);

        let reopened_cache = build_hybrid_split_cache(
            dir.path(),
            8 * 1024 * 1024,
            4 * 1024 * 1024,
            16 * 1024 * 1024,
        )
        .await
        .unwrap();
        let reopened_db = Db::builder("range_1", store.clone())
            .with_settings(test_settings())
            .with_db_cache(reopened_cache.clone(), 1)
            .with_block_cache_policy(warm_policy())
            .build()
            .await
            .unwrap();
        let gets_before_warm = store.compacted_gets();
        for i in 0..200 {
            let key = format!("k{i:06}");
            assert!(reopened_db.get(key.as_bytes()).await.unwrap().is_some());
        }
        let warm_reopen_gets = store.compacted_gets() - gets_before_warm;
        reopened_db.close().await.unwrap();
        reopened_cache.close().await.unwrap();

        // Compare against a cold reopen (empty cache) to prove data blocks came from SSD.
        let cold_cache = build_memory_cache(8 * 1024 * 1024, 4 * 1024 * 1024);
        let cold_db = Db::builder("range_1", store.clone())
            .with_settings(test_settings())
            .with_db_cache(cold_cache.clone(), 1)
            .with_block_cache_policy(warm_policy())
            .build()
            .await
            .unwrap();
        let gets_before_cold = store.compacted_gets();
        for i in 0..200 {
            let key = format!("k{i:06}");
            assert!(cold_db.get(key.as_bytes()).await.unwrap().is_some());
        }
        let cold_reopen_gets = store.compacted_gets() - gets_before_cold;
        cold_db.close().await.unwrap();
        cold_cache.close().await.unwrap();

        assert!(
            warm_reopen_gets < cold_reopen_gets,
            "warm SSD reopen ({warm_reopen_gets} GETs) must fetch fewer SST ranges than cold reopen ({cold_reopen_gets} GETs)"
        );
    }

    #[tokio::test]
    async fn hybrid_cache_isolates_scopes_across_ranges() {
        let dir = TempDir::new().unwrap();
        let store1 = Arc::new(CountingObjectStore::new(Arc::new(InMemory::new())));
        let store2 = Arc::new(CountingObjectStore::new(Arc::new(InMemory::new())));
        let cache: Arc<dyn DbCache> = build_hybrid_split_cache(
            dir.path(),
            8 * 1024 * 1024,
            4 * 1024 * 1024,
            16 * 1024 * 1024,
        )
        .await
        .unwrap();

        let db1 = Db::builder("range_a", store1.clone())
            .with_settings(test_settings())
            .with_db_cache(cache.clone(), 1)
            .with_block_cache_policy(warm_policy())
            .build()
            .await
            .unwrap();
        let db2 = Db::builder("range_b", store2.clone())
            .with_settings(test_settings())
            .with_db_cache(cache.clone(), 2)
            .with_block_cache_policy(warm_policy())
            .build()
            .await
            .unwrap();
        seed_db(&db1, 64).await;
        seed_db(&db2, 64).await;

        db1.flush_cache_to_disk().await.unwrap();

        let s1_before = store1.compacted_gets();
        let s2_before = store2.compacted_gets();
        for i in 0..64 {
            let key = format!("k{i:06}");
            assert!(db1.get(key.as_bytes()).await.unwrap().is_some());
            assert!(db2.get(key.as_bytes()).await.unwrap().is_some());
        }
        assert_eq!(store1.compacted_gets(), s1_before);
        assert_eq!(store2.compacted_gets(), s2_before);

        db1.close().await.unwrap();
        db2.close().await.unwrap();
        cache.close().await.unwrap();
    }
}
