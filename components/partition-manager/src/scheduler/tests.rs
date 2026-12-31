use super::*;
use partition_api::{
    Assignment, PartitionKey, RangePartition, TableId,
    control::{PartitionSpec, Server},
};

fn test_catalog(inc1: Uuid, inc2: Uuid, inc3: Uuid) -> Catalog {
    let mut catalog = Catalog::default();
    let table = TableId(1);
    let specs = vec![
        PartitionSpec {
            range: RangePartition {
                id: PartitionId(1),
                table,
                lower: None,
                upper: Some(PartitionKey::new(1, "m")),
            },
            generation: Uuid::from_u128(1),
            binding: "file:///tmp/r1".into(),
            managed_failover: false,
        },
        PartitionSpec {
            range: RangePartition {
                id: PartitionId(2),
                table,
                lower: Some(PartitionKey::new(1, "m")),
                upper: None,
            },
            generation: Uuid::from_u128(2),
            binding: "file:///tmp/r2".into(),
            managed_failover: false,
        },
    ];
    catalog.map.tables.insert(1, specs.clone());
    for (id, inc) in [(1, inc1), (2, inc2), (3, inc3)] {
        catalog.map.servers.insert(
            id,
            Server {
                id,
                incarnation: inc,
                endpoint: format!("127.0.0.1:790{id}"),
            },
        );
    }
    for spec in specs {
        catalog.map.routes.insert(
            spec.range.id.0,
            Assignment {
                range: spec.range,
                generation: spec.generation,
                server_id: 1,
                incarnation: inc1,
                epoch: 1,
            },
        );
    }
    catalog
}

#[test]
fn planner_requires_sustained_load_prefers_distinct_failure_domain_and_respects_cooldown() {
    let (inc1, inc2, inc3) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let catalog = test_catalog(inc1, inc2, inc3);
    let mut balancer = RangeBalancer::new(BalancerConfig {
        max_concurrent_moves: 1,
        cooldown: Duration::from_secs(30),
        overload_ops_threshold: 500,
        min_improvement_ratio: 0.25,
        min_sustained_samples: 2,
    });

    let loads = vec![
        ServerLoad {
            server_id: 1,
            incarnation: inc1,
            profile: TableProfile {
                storage_class: 2,
                replication_factor: 2,
            },
            failure_domain: "az-a".into(),
            ranges: vec![
                RangeLoad {
                    partition_id: 1,
                    ops_per_sec: 400,
                    pending_bytes: 0,
                    throttles: 0,
                },
                RangeLoad {
                    partition_id: 2,
                    ops_per_sec: 400,
                    pending_bytes: 0,
                    throttles: 0,
                },
            ],
        },
        ServerLoad {
            server_id: 2,
            incarnation: inc2,
            profile: TableProfile {
                storage_class: 2,
                replication_factor: 2,
            },
            failure_domain: "az-a".into(),
            ranges: vec![],
        },
        ServerLoad {
            server_id: 3,
            incarnation: inc3,
            profile: TableProfile {
                storage_class: 2,
                replication_factor: 2,
            },
            failure_domain: "az-b".into(),
            ranges: vec![],
        },
    ];

    let t0 = Instant::now();
    let mut managed = catalog.clone();
    let profile = crate::TableProfile {
        storage_class: 2,
        replication_factor: 3,
    };
    managed.map.profiles.insert(1, profile);
    for _ in 0..2 {
        assert!(
            balancer.plan(&managed, &loads, t0).is_none(),
            "RF2 target cannot take RF3 range"
        );
    }
    // Sample 1: sustained requirement not met yet -> None.
    assert!(balancer.plan(&catalog, &loads, t0).is_none());
    // Sample 2: sustained imbalance confirmed -> moves range 1 to server 3 (distinct az-b!).
    let mv = balancer
        .plan(&catalog, &loads, t0 + Duration::from_secs(1))
        .expect("expected BeginMove");
    assert_eq!(
        mv,
        Change::BeginMove {
            partition: PartitionId(1),
            expected_epoch: 1,
            target: 3,
            incarnation: inc3,
        }
    );

    // Immediately trying again for range 1 is blocked by cooldown (range 2 is still eligible
    // after 2 samples, while range 1 stays cooled down).
    let single_hot = vec![
        ServerLoad {
            server_id: 1,
            incarnation: inc1,
            profile: TableProfile {
                storage_class: 2,
                replication_factor: 2,
            },
            failure_domain: "az-a".into(),
            ranges: vec![
                RangeLoad {
                    partition_id: 1,
                    ops_per_sec: 800,
                    pending_bytes: 0,
                    throttles: 0,
                },
                RangeLoad {
                    partition_id: 2,
                    ops_per_sec: 0,
                    pending_bytes: 0,
                    throttles: 0,
                },
            ],
        },
        ServerLoad {
            server_id: 3,
            incarnation: inc3,
            profile: TableProfile {
                storage_class: 2,
                replication_factor: 2,
            },
            failure_domain: "az-b".into(),
            ranges: vec![],
        },
    ];
    assert!(
        balancer
            .plan(&catalog, &single_hot, t0 + Duration::from_secs(5))
            .is_none(),
        "cooldown and single-hot-range anti-oscillation must block move"
    );
}

#[test]
fn planner_rejects_moving_single_unmanageably_hot_range_that_only_shifts_hotspot() {
    let (inc1, inc2, inc3) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let catalog = test_catalog(inc1, inc2, inc3);
    let mut balancer = RangeBalancer::new(BalancerConfig {
        min_sustained_samples: 1,
        overload_ops_threshold: 500,
        min_improvement_ratio: 0.20,
        ..Default::default()
    });
    // Range 1 has 950 ops/s and Range 2 has 50 ops/s (total 1000). Moving Range 1 shifts
    // 950 ops/s to server 2 (only 5% peak reduction < 20%); moving Range 2 only reduces
    // server 1 to 950 (only 5% < 20%) -> planner refuses to thrash!
    let loads = vec![
        ServerLoad {
            server_id: 1,
            incarnation: inc1,
            profile: TableProfile {
                storage_class: 2,
                replication_factor: 2,
            },
            failure_domain: "az-a".into(),
            ranges: vec![
                RangeLoad {
                    partition_id: 1,
                    ops_per_sec: 950,
                    pending_bytes: 0,
                    throttles: 0,
                },
                RangeLoad {
                    partition_id: 2,
                    ops_per_sec: 50,
                    pending_bytes: 0,
                    throttles: 0,
                },
            ],
        },
        ServerLoad {
            server_id: 2,
            incarnation: inc2,
            profile: TableProfile {
                storage_class: 2,
                replication_factor: 2,
            },
            failure_domain: "az-b".into(),
            ranges: vec![],
        },
    ];
    assert!(balancer.plan(&catalog, &loads, Instant::now()).is_none());
}
