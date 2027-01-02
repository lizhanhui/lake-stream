use super::cache::CatalogCache;
use super::*;

#[test]
fn batch_limit_accounts_for_framing_and_default_capacity() {
    assert!(validate_batch_limit(1_048_588, 0).is_ok());
    assert!(validate_batch_limit(1008, 1024).is_ok());
    assert!(validate_batch_limit(1009, 1024).is_err());
    assert!(validate_batch_limit(64 * 1024 * 1024, 0).is_err());
}

#[test]
fn validates_kafka_topic_names() {
    assert!(TopicCatalog::validate_topic_name("orders.created").is_ok());
    assert!(TopicCatalog::validate_topic_name("my_topic-123").is_ok());
    assert!(TopicCatalog::validate_topic_name("").is_err());
    assert!(TopicCatalog::validate_topic_name(".").is_err());
    assert!(TopicCatalog::validate_topic_name("..").is_err());
    assert!(TopicCatalog::validate_topic_name("bad/topic").is_err());
    assert!(TopicCatalog::validate_topic_name("bad topic").is_err());
    assert!(TopicCatalog::validate_topic_name(&"a".repeat(250)).is_err());
}

fn sample_topic(id: Uuid, name: &str, max_bytes: i32) -> Arc<TopicInfo> {
    Arc::new(TopicInfo {
        topic_id: id,
        name: name.to_string(),
        num_partitions: 1,
        replication_factor: 3,
        storage_class: StorageClass::Memory,
        timestamp_type: TimestampType::CreateTime,
        retention_ms: 604_800_000,
        max_message_bytes: max_bytes,
        mqtt_partition_strategy: MqttPartitionStrategy::Topic,
        partitions: vec![PartitionMeta {
            partition: 0,
            stream_id: StreamId(1),
        }],
    })
}

#[test]
fn catalog_cache_swr_respects_generation_guard() {
    let mut cache = CatalogCache::default();
    let id = Uuid::new_v4();
    let t0 = Instant::now();
    cache.insert_entry(sample_topic(id, "orders", 1024), t0, true);
    let gen_before_invalidation = cache.generation;

    cache.generation = cache.generation.wrapping_add(1);
    cache.by_name.remove("orders");
    cache.by_id.remove(&id);

    cache.apply_background_refresh(
        gen_before_invalidation,
        Some("orders"),
        None,
        Ok(Some(sample_topic(id, "orders", 2048))),
        Instant::now(),
    );
    assert!(!cache.by_name.contains_key("orders"));
    assert!(!cache.by_id.contains_key(&id));

    cache.insert_entry(sample_topic(id, "orders", 1024), t0, true);
    let current_gen = cache.generation;
    cache.apply_background_refresh(
        current_gen,
        Some("orders"),
        None,
        Ok(Some(sample_topic(id, "orders", 4096))),
        Instant::now(),
    );
    assert_eq!(cache.by_name["orders"].info.max_message_bytes, 4096);
    assert_eq!(cache.by_id[&id].info.max_message_bytes, 4096);

    cache.apply_background_refresh(current_gen, Some("orders"), None, Ok(None), Instant::now());
    assert!(!cache.by_name.contains_key("orders"));
    assert!(!cache.by_id.contains_key(&id));
}
