//! Run only via the disposable cluster harness; this probe seals a test stream.
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::types::{Epoch, NodeState};
use partition_client::{
    Condition, Key, Mutation, PartitionClient, PartitionId, PartitionKey, RangePartition, TableId,
};
use partition_server::{OpenMode, PartitionStore, RangeConfig};
use std::{
    env, fs,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;

fn batch(i: u64) -> [Mutation; 2] {
    [
        Mutation::put(
            Key::new(TableId(11), 1, format!("key/{i}"), "value"),
            format!("value-{i}"),
        )
        .when(Condition::Absent),
        Mutation::put(
            Key::new(TableId(11), 1, format!("key/{i}"), "pair"),
            format!("pair-{i}"),
        ),
    ]
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().collect();
    let [_, mode, addr, dir, rf] = args.as_slice() else {
        return Err("expected seed|recover SM_ADDR DIRECTORY RF".into());
    };
    let dir = PathBuf::from(dir);
    let recover = match mode.as_str() {
        "recover" => true,
        "seed" => false,
        _ => return Err("invalid mode".into()),
    };
    if !recover {
        fs::create_dir(&dir)?;
        fs::write(dir.join("generation"), Uuid::new_v4().to_string())?;
    }
    let generation = fs::read_to_string(dir.join("generation"))?;
    let cfg = RangeConfig {
        mode: if recover {
            OpenMode::Open
        } else {
            OpenMode::Create
        },
        object_store_url: url::Url::from_directory_path(&dir).unwrap().to_string(),
        generation,
        range: RangePartition {
            id: PartitionId(17),
            table: TableId(11),
            lower: Some(PartitionKey::new(1, "key/")),
            upper: Some(PartitionKey::new(1, "key0")),
        },
        replication_factor: rf.parse()?,
        max_in_flight: 5,
        keepalive_ms: 200,
        storage_class: partition_server::WalStorageClass::JournalS3,
        receipt_ttl_ms: 0,
        slatedb: partition_server::SlateDbConfig::default(),
        db_cache: None,
    };
    let client = Arc::new(ClusterClient::new(vec![addr.clone()]));
    let sm = StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT).await?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while sm
        .describe_node(None)
        .await?
        .iter()
        .filter(|n| n.state == NodeState::Alive)
        .count()
        < cfg.replication_factor as usize
    {
        assert!(Instant::now() < deadline, "extent nodes did not start");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let name = cfg.stream_name();
    if recover {
        let stream = client.describe_stream_by_name(&name).await?;
        let epoch = Epoch(fs::read_to_string(dir.join("epoch"))?.parse()?);
        sm.seal(stream, epoch).await?;
        let mut changed = cfg.clone();
        changed.range.upper = None;
        assert!(matches!(
            PartitionStore::start(&changed, "kv-test", client.clone()).await,
            Err(partition_client::Error::Invalid { .. })
        ));
        changed = cfg.clone();
        changed.generation = Uuid::new_v4().to_string();
        assert!(matches!(
            PartitionStore::start(&changed, "kv-test", client.clone()).await,
            Err(partition_client::Error::Invalid { .. })
        ));
        assert!(
            PartitionStore::start(&cfg, "other-cluster", client.clone())
                .await
                .is_err()
        );
    }
    let store = Arc::new(PartitionStore::start(&cfg, "kv-test", client.clone()).await?);
    let db = PartitionClient::direct(store.clone());
    let key = Key::new(TableId(11), 1, "key/1", "value");
    if !recover {
        let stream = client.describe_stream_by_name(&name).await?;
        let (_, epoch, _) = client
            .wait_stream_ready(stream, Duration::from_secs(10))
            .await?;
        fs::write(dir.join("epoch"), epoch.0.to_string())?;
        for i in 1..=128 {
            assert_eq!(db.write_batch(Uuid::from_u128(1), &batch(i)).await?, i);
        }
        assert_eq!(
            db.compare_and_set(Uuid::from_u128(129), key, 1, "newer".into())
                .await?,
            129
        );
        println!(
            "RF{rf}: 128 paired batches and a replacement acknowledged; exiting without close"
        );
        std::process::exit(0);
    }
    for i in 1..=128 {
        let [a, b] = batch(i);
        let records = db.multi_get(&[a.key, b.key]).await?;
        let value = if i == 1 {
            "newer".to_string()
        } else {
            format!("value-{i}")
        };
        assert_eq!(records[0].as_ref().unwrap().value, value);
        assert_eq!(records[1].as_ref().unwrap().value, format!("pair-{i}"));
        assert_eq!(db.write_batch(Uuid::from_u128(1), &batch(i)).await?, i);
    }
    assert_eq!(db.get(&key).await?.unwrap().value, "newer");
    assert_eq!(db.delete_if_version(Uuid::new_v4(), key, 129).await?, 130);
    store.close().await?;
    println!("RF{rf}: recovered paired records, original retry results and monotonic revision 130");
    Ok(())
}
