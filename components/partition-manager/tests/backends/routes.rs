//! Backend parity tests for incarnation-scoped MQTT route checkpoints (`ApplyRouteDelta`,
//! `ReadRoutes`, `DropRoutes`) across MySQL and 3-voter OpenRaft + RocksDB.

use std::sync::Arc;

use partition_api::broker::{
    BrokerAdvertisement, BrokerCaller, BrokerError, BrokerMutation, BrokerQuery, BrokerResult,
    OrdinaryRouteChange, SharedRouteChange,
};
use partition_client::{BrokerClientError, BrokerMetadataClient, Managers};
use partition_manager::{PartitionManager, serve};
use tokio::net::TcpListener;
use uuid::Uuid;

use super::leader;

#[derive(Debug, PartialEq, Eq)]
pub struct RoutesSummary {
    pub version_after_delta1: u64,
    pub version_after_delta2: u64,
    pub ordinary_filters: Vec<String>,
    pub shared_entries: Vec<(String, String, u32)>,
    pub dropped_count: u32,
    pub remaining_after_drop: usize,
}

fn mqtt_adv(host: &str) -> BrokerAdvertisement {
    BrokerAdvertisement {
        host: host.into(),
        kafka_port: 0,
        mqtt_port: 1883,
        mesh_port: 9093,
        ps_endpoint: format!("{host}:7921"),
        sqs_enabled: false,
        rack: String::new(),
    }
}

pub async fn exercise_mqtt_routes(
    cluster: &str,
    mut nodes: Vec<PartitionManager>,
) -> RoutesSummary {
    let leader_idx = leader(&nodes).await;
    let follower_idx = (leader_idx + 1) % nodes.len();
    let follower_pm = Arc::new(nodes.remove(follower_idx));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let serve_task = tokio::spawn(serve(listener, Arc::clone(&follower_pm)));

    let client = BrokerMetadataClient::new(Managers {
        cluster: cluster.into(),
        endpoints: vec![addr],
    });
    let _ = client.get_policy().await.unwrap();
    let vu = client.next_valid_until_ms().await.unwrap();

    // Register peer 1 (inc=10) and peer 2 (inc=20).
    let (p1, _) = client
        .register(
            Uuid::new_v4(),
            vu,
            Uuid::new_v4(),
            Some(1),
            None,
            10,
            mqtt_adv("10.0.0.1"),
        )
        .await
        .unwrap();
    let (p2, _) = client
        .register(
            Uuid::new_v4(),
            vu,
            Uuid::new_v4(),
            Some(2),
            None,
            20,
            mqtt_adv("10.0.0.2"),
        )
        .await
        .unwrap();
    let caller1 = BrokerCaller::Registered(p1.peer);
    let caller2 = BrokerCaller::Registered(p2.peer);

    // 1. ApplyRouteDelta #1 at base_route_version = 0, plus lost-ACK replay check (must not double weights!).
    let req1 = Uuid::new_v4();
    let vu1 = client.next_valid_until_ms().await.unwrap();
    let op1 = BrokerMutation::ApplyRouteDelta {
        base_route_version: 0,
        ordinary: vec![
            OrdinaryRouteChange {
                filter: "sensors/+/temp".into(),
                present: true,
            },
            OrdinaryRouteChange {
                filter: "alerts/#".into(),
                present: true,
            },
        ],
        shared: vec![
            SharedRouteChange {
                share_group: "workers".into(),
                filter: "jobs/+".into(),
                local_members: 3,
            },
            SharedRouteChange {
                share_group: "audit".into(),
                filter: "events/#".into(),
                local_members: 1,
            },
        ],
    };
    let (BrokerResult::ApplyRouteDelta(d1), replay1) = client
        .mutate_with_identity(req1, vu1, caller1, op1.clone(), None)
        .await
        .unwrap()
    else {
        panic!("expected ApplyRouteDelta #1");
    };
    assert!(!replay1);
    assert_eq!(d1.route_version, 1);

    let (BrokerResult::ApplyRouteDelta(d1_rep), is_rep) = client
        .mutate_with_identity(req1, vu1, caller1, op1, None)
        .await
        .unwrap()
    else {
        panic!("expected ApplyRouteDelta replay");
    };
    assert!(is_rep);
    assert_eq!(d1_rep.route_version, 1);

    // Stale base_route_version = 0 with a new request_id must Conflict(1)!
    let stale_err = client
        .mutate(
            caller1,
            BrokerMutation::ApplyRouteDelta {
                base_route_version: 0,
                ordinary: vec![OrdinaryRouteChange {
                    filter: "x".into(),
                    present: true,
                }],
                shared: Vec::new(),
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        stale_err,
        BrokerClientError::Broker(BrokerError::Conflict { current_version: 1 })
    );

    // 2. ApplyRouteDelta #2: remove one ordinary filter, zero-delete one shared route, update another.
    let (BrokerResult::ApplyRouteDelta(d2), _) = client
        .mutate(
            caller1,
            BrokerMutation::ApplyRouteDelta {
                base_route_version: 1,
                ordinary: vec![OrdinaryRouteChange {
                    filter: "alerts/#".into(),
                    present: false,
                }],
                shared: vec![
                    SharedRouteChange {
                        share_group: "audit".into(),
                        filter: "events/#".into(),
                        local_members: 0, // delete
                    },
                    SharedRouteChange {
                        share_group: "workers".into(),
                        filter: "jobs/+".into(),
                        local_members: 5,
                    },
                ],
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected ApplyRouteDelta #2");
    };
    assert_eq!(d2.route_version, 2);

    // ReadRoutes returns exact ordinary + shared state at version 2.
    let BrokerResult::ReadRoutes(rr) = client
        .query(
            BrokerQuery::ReadRoutes {
                peer: p1.peer,
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected ReadRoutes");
    };
    assert_eq!(rr.route_version, 2);
    let ordinary_filters = rr.ordinary;
    let shared_entries: Vec<(String, String, u32)> = rr
        .shared
        .into_iter()
        .map(|s| (s.share_group, s.filter, s.local_members))
        .collect();
    assert_eq!(ordinary_filters, vec!["sensors/+/temp"]);
    assert_eq!(shared_entries, vec![("workers".into(), "jobs/+".into(), 5)]);

    // 3. DropRoutes on a STILL-LIVE peer must fail with Conflict!
    let live_drop = client
        .mutate(
            caller2,
            BrokerMutation::DropRoutes {
                dead_peer: p1.peer,
                cursor: None,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        live_drop,
        BrokerClientError::Broker(BrokerError::Conflict { .. })
    ));

    // 4. Replace peer 1 with a new incarnation (inc=11) -> old inc=10 is dead, new inc=11 has clean routes!
    let (p1_new, _) = client
        .register(
            Uuid::new_v4(),
            vu1,
            Uuid::new_v4(),
            Some(1),
            Some(p1.peer),
            11,
            mqtt_adv("10.0.0.1"),
        )
        .await
        .unwrap();
    // Add one route on new inc=11 so we prove DropRoutes on dead inc=10 does NOT touch inc=11!
    client
        .mutate(
            BrokerCaller::Registered(p1_new.peer),
            BrokerMutation::ApplyRouteDelta {
                base_route_version: 0,
                ordinary: vec![OrdinaryRouteChange {
                    filter: "fresh/topic".into(),
                    present: true,
                }],
                shared: Vec::new(),
            },
            None,
        )
        .await
        .unwrap();

    // Now DropRoutes on confirmed-dead inc=10 succeeds and deletes ONLY inc=10's 2 rows!
    let (BrokerResult::DropRoutes(dr), _) = client
        .mutate(
            caller2,
            BrokerMutation::DropRoutes {
                dead_peer: p1.peer,
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected DropRoutes");
    };
    assert!(dr.done);
    assert_eq!(dr.deleted, 2);

    // Verify inc=10 is empty while inc=11 still has its route intact!
    let BrokerResult::ReadRoutes(rr_old) = client
        .query(
            BrokerQuery::ReadRoutes {
                peer: p1.peer,
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected ReadRoutes old");
    };
    let remaining_after_drop = rr_old.ordinary.len() + rr_old.shared.len();
    assert_eq!(remaining_after_drop, 0);

    let BrokerResult::ReadRoutes(rr_new) = client
        .query(
            BrokerQuery::ReadRoutes {
                peer: p1_new.peer,
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected ReadRoutes new");
    };
    assert_eq!(rr_new.ordinary, vec!["fresh/topic"]);

    serve_task.abort();
    follower_pm.stop().await.unwrap();
    for node in nodes {
        node.stop().await.unwrap();
    }

    RoutesSummary {
        version_after_delta1: d1.route_version,
        version_after_delta2: d2.route_version,
        ordinary_filters,
        shared_entries,
        dropped_count: dr.deleted,
        remaining_after_drop,
    }
}
