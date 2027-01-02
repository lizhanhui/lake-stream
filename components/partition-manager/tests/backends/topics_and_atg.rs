//! Backend parity tests for PM topics, split-generation bindings, and commit-ordered ATG
//! (MySQL vs 3-voter OpenRaft + RocksDB).

use std::sync::Arc;

use partition_api::broker::algo::derive_atg_child_node_id;
use partition_api::broker::{
    AtgBranchKind, AtgNamespaceRoot, AtgStreamSpec, BindingChange, BrokerAdvertisement,
    BrokerCaller, BrokerError, BrokerMutation, BrokerQuery, BrokerResult, ROOT_DOLLAR,
    ROOT_STANDARD, TopicExtentPolicy, TopicLookupKey, TopicSpec, TopicState,
};
use partition_client::{BrokerClientError, BrokerMetadataClient, Managers};
use partition_manager::{PartitionManager, serve};
use tokio::net::TcpListener;
use uuid::Uuid;

use super::leader;

#[derive(Debug, PartialEq, Eq)]
pub struct TopicsAndAtgSummary {
    pub first_seq: u64,
    pub reused_seq: u64,
    pub binding_filters_after_changes: Vec<String>,
    pub atg_a_wildcard: bool,
    pub atg_b_wildcard: bool,
    pub atg_c_wildcard: bool,
    pub atg_a_again_wildcard: bool,
    pub atg_zero_threshold_wildcard: bool,
    pub atg_zero_next_level_ok: bool,
    pub atg_terminal_stream_id: Option<u32>,
    pub atg_read_epoch: u64,
}

fn sample_extent() -> TopicExtentPolicy {
    TopicExtentPolicy {
        min_capacity: 262_144,
        max_capacity: 16_777_216,
        cache: true,
        scale_factor: 2,
        enable_extent_pool: false,
    }
}

fn sample_spec(name: &str, num_partitions: i32) -> TopicSpec {
    TopicSpec {
        name: name.into(),
        num_partitions,
        replication_factor: 2,
        storage_class: 1,
        timestamp_type: 1,
        retention_ms: 604_800_000,
        max_message_bytes: 1_048_588,
        mqtt_partition_strategy: 0,
        extent_policy: sample_extent(),
        default_filter: name.replace('.', "/"),
        initial_custom_filters: vec!["orders/+/created".into()],
        staged_bindings_gen: None,
    }
}

pub async fn exercise_topics_bindings_and_atg(
    cluster: &str,
    mut nodes: Vec<PartitionManager>,
) -> TopicsAndAtgSummary {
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
    let (reg, _) = client
        .register(
            Uuid::new_v4(),
            vu,
            Uuid::new_v4(),
            None,
            None,
            11,
            BrokerAdvertisement {
                host: "10.0.0.1".into(),
                kafka_port: 9092,
                mqtt_port: 1883,
                mesh_port: 9093,
                ps_endpoint: "10.0.0.1:7921".into(),
                sqs_enabled: false,
                rack: String::new(),
            },
        )
        .await
        .unwrap();
    let caller = BrokerCaller::Registered(reg.peer);

    // 1. BeginTopic reserves name in Provisioning (invisible to GetTopic, returns TopicInProgress to racers).
    let tid1 = Uuid::new_v4();
    let op1 = Uuid::new_v4();
    let (BrokerResult::BeginTopic(bt1), _) = client
        .mutate(
            caller,
            BrokerMutation::BeginTopic {
                op_id: op1,
                topic_id: tid1,
                spec: sample_spec("orders.created", 2),
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected BeginTopic");
    };
    assert_eq!(bt1.token.provision_seq, 1);

    let BrokerResult::TopicLookup(tl_hidden) = client
        .query(
            BrokerQuery::GetTopic {
                key: TopicLookupKey::Name("orders.created".into()),
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected TopicLookup");
    };
    assert!(tl_hidden.topic.is_none());

    let racer_err = client
        .mutate(
            caller,
            BrokerMutation::BeginTopic {
                op_id: Uuid::new_v4(),
                topic_id: Uuid::new_v4(),
                spec: sample_spec("orders.created", 2),
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        racer_err,
        BrokerClientError::Broker(BrokerError::TopicInProgress {
            state: TopicState::Provisioning,
            topic_id: tid1,
            op_id: op1,
        })
    );

    // 2. RecordPartition (idempotent repeat + conflict on different stream_id) -> PublishTopic.
    for (p, sid) in [(0, 1001u32), (0, 1001u32), (1, 1002u32)] {
        client
            .mutate(
                caller,
                BrokerMutation::RecordPartition {
                    op_id: op1,
                    topic_id: tid1,
                    partition_idx: p,
                    stream_id: sid,
                },
                None,
            )
            .await
            .unwrap();
    }
    let bad_part = client
        .mutate(
            caller,
            BrokerMutation::RecordPartition {
                op_id: op1,
                topic_id: tid1,
                partition_idx: 0,
                stream_id: 9999,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        bad_part,
        BrokerClientError::Broker(BrokerError::Conflict { .. })
    ));

    let (BrokerResult::PublishTopic(pub1), _) = client
        .mutate(
            caller,
            BrokerMutation::PublishTopic {
                op_id: op1,
                topic_id: tid1,
                bindings_gen: bt1.bindings_gen,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected PublishTopic");
    };

    // Active topic is now visible and returns TopicAlreadyActive on duplicate BeginTopic.
    let dup_active = client
        .mutate(
            caller,
            BrokerMutation::BeginTopic {
                op_id: Uuid::new_v4(),
                topic_id: Uuid::new_v4(),
                spec: sample_spec("orders.created", 2),
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        dup_active,
        BrokerClientError::Broker(BrokerError::TopicAlreadyActive { topic_id: tid1 })
    );

    // 3. ChangeBindings: Add + Subtract + Clear protect default filter; stale CAS conflicts.
    let (BrokerResult::ChangeBindings(cb1), _) = client
        .mutate(
            caller,
            BrokerMutation::ChangeBindings {
                topic_id: tid1,
                expected_bindings_version: pub1.bindings_version,
                change: BindingChange::Add(vec!["shop/#".into(), "orders/created".into()]),
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected ChangeBindings");
    };
    let stale_cb = client
        .mutate(
            caller,
            BrokerMutation::ChangeBindings {
                topic_id: tid1,
                expected_bindings_version: pub1.bindings_version,
                change: BindingChange::Clear,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        stale_cb,
        BrokerClientError::Broker(BrokerError::Conflict { .. })
    ));
    let (BrokerResult::ChangeBindings(cb2), _) = client
        .mutate(
            caller,
            BrokerMutation::ChangeBindings {
                topic_id: tid1,
                expected_bindings_version: cb1.bindings_version,
                change: BindingChange::Subtract(vec![
                    "orders/+/created".into(),
                    "orders/created".into(), // protected default must survive!
                ]),
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected ChangeBindings");
    };
    let BrokerResult::Bindings(bp) = client
        .query(
            BrokerQuery::ListBindings {
                topic_id: Some(tid1),
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected Bindings");
    };
    let mut binding_filters_after_changes: Vec<String> = bp
        .bindings
        .into_iter()
        .map(|b| format!("{}:{}", b.topic_filter, b.is_default))
        .collect();
    binding_filters_after_changes.sort();
    assert_eq!(
        binding_filters_after_changes,
        vec!["orders/created:true", "shop/#:false"]
    );

    // 4. Delete lifecycle gated on RecordCreatesClosed -> RecordStreamRemoved -> PurgeTopicPage -> FinishDelete.
    let del_op = Uuid::new_v4();
    client
        .mutate(
            caller,
            BrokerMutation::BeginDelete {
                op_id: del_op,
                topic_id: tid1,
                expected_topic_version: cb2.topic_version,
            },
            None,
        )
        .await
        .unwrap();

    // Must reject RecordStreamRemoved before RecordCreatesClosed!
    let pre_close_err = client
        .mutate(
            caller,
            BrokerMutation::RecordStreamRemoved {
                op_id: del_op,
                topic_id: tid1,
                partition_idx: 0,
                stream_id: Some(1001),
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        pre_close_err,
        BrokerClientError::Broker(BrokerError::Invalid { .. })
    ));

    client
        .mutate(
            caller,
            BrokerMutation::RecordCreatesClosed {
                op_id: del_op,
                topic_id: tid1,
                token: bt1.token,
            },
            None,
        )
        .await
        .unwrap();
    for (p, sid) in [(0, Some(1001)), (1, Some(1002))] {
        client
            .mutate(
                caller,
                BrokerMutation::RecordStreamRemoved {
                    op_id: del_op,
                    topic_id: tid1,
                    partition_idx: p,
                    stream_id: sid,
                },
                None,
            )
            .await
            .unwrap();
    }
    let (BrokerResult::PurgeTopicPage(purge), _) = client
        .mutate(
            caller,
            BrokerMutation::PurgeTopicPage {
                op_id: del_op,
                topic_id: tid1,
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected PurgeTopicPage");
    };
    assert!(purge.done);
    client
        .mutate(
            caller,
            BrokerMutation::FinishDelete {
                op_id: del_op,
                topic_id: tid1,
            },
            None,
        )
        .await
        .unwrap();

    // Name is now reusable with a fresh UUID and higher provision_seq!
    let (BrokerResult::BeginTopic(bt2), _) = client
        .mutate(
            caller,
            BrokerMutation::BeginTopic {
                op_id: Uuid::new_v4(),
                topic_id: Uuid::new_v4(),
                spec: sample_spec("orders.created", 1),
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected BeginTopic on reused name");
    };
    assert_eq!(bt2.token.provision_seq, 2);

    // 5. ATG tests (policy thresholds = [2, 0] configured by caller):
    // Depth 0 threshold = 2: a -> exact, b -> exact + creates '+', c -> '+', a again -> exact!
    let step = |parent, ns, depth, seg: &str| {
        let client = client.clone();
        let seg = seg.to_owned();
        async move {
            let (BrokerResult::StepAtg(r), _) = client
                .mutate(
                    caller,
                    BrokerMutation::StepAtg {
                        parent_node_id: parent,
                        namespace: ns,
                        depth,
                        segment: seg,
                    },
                    None,
                )
                .await
                .unwrap()
            else {
                panic!("expected StepAtg");
            };
            r
        }
    };

    let sa = step(ROOT_STANDARD, AtgNamespaceRoot::Standard, 0, "a").await;
    let sb = step(ROOT_STANDARD, AtgNamespaceRoot::Standard, 0, "b").await;
    let sc = step(ROOT_STANDARD, AtgNamespaceRoot::Standard, 0, "c").await;
    let sa2 = step(ROOT_STANDARD, AtgNamespaceRoot::Standard, 0, "a").await;
    assert_eq!(sa.child_node_id, sa2.child_node_id);
    assert_ne!(sa.child_node_id, sb.child_node_id);
    assert!(!sa.used_wildcard && !sb.used_wildcard && sc.used_wildcard && !sa2.used_wildcard);

    // Depth 1 threshold = 0: first segment creates '+' branch AND child node, and depth 2 resolves through it!
    let sz = step(sa.child_node_id, AtgNamespaceRoot::Standard, 1, "dev1").await;
    assert!(sz.used_wildcard);
    let sz_repeat = step(sa.child_node_id, AtgNamespaceRoot::Standard, 1, "dev2").await;
    assert_eq!(sz_repeat.child_node_id, sz.child_node_id);
    assert_eq!(sz_repeat.atg_epoch, sz.atg_epoch); // no additional epoch on repeat!
    let s_next = step(sz.child_node_id, AtgNamespaceRoot::Standard, 2, "temp").await;
    assert!(s_next.used_wildcard);

    // Dollar namespace isolation.
    let s_dollar = step(ROOT_DOLLAR, AtgNamespaceRoot::SystemDollar, 0, "$SYS").await;
    assert_ne!(s_dollar.child_node_id, sa.child_node_id);

    // Terminal ATG stream publish & pinned ReadAtgPage join.
    let route_hash =
        derive_atg_child_node_id(s_next.child_node_id, AtgBranchKind::TerminalStream, b"");
    let atg_spec = AtgStreamSpec {
        replication_factor: 2,
        storage_class: 1,
        timestamp_type: 1,
        extent_policy: sample_extent(),
    };
    client
        .mutate(
            caller,
            BrokerMutation::BeginAtgStream {
                parent_node_id: s_next.child_node_id,
                route_hash,
                route_pattern: "a/+/+".into(),
                spec: atg_spec,
            },
            None,
        )
        .await
        .unwrap();
    let (BrokerResult::PublishAtgStream(pub_atg), _) = client
        .mutate(
            caller,
            BrokerMutation::PublishAtgStream {
                parent_node_id: s_next.child_node_id,
                route_hash,
                stream_id: 7777,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected PublishAtgStream");
    };
    assert_eq!(pub_atg.stream_id, 7777);
    assert!(pub_atg.won_race);

    let BrokerResult::AtgPage(atg_page) = client
        .query(BrokerQuery::ReadAtgPage { cursor: None }, None)
        .await
        .unwrap()
    else {
        panic!("expected AtgPage");
    };
    // Verify strictly ascending gapless epochs 1..=read_epoch and joined terminal_stream_id!
    for (idx, entry) in atg_page.entries.iter().enumerate() {
        assert_eq!(entry.atg_epoch, (idx + 1) as u64);
    }
    let term_sid = atg_page
        .entries
        .iter()
        .find(|e| e.branch_kind == AtgBranchKind::TerminalStream && e.child_node_id == route_hash)
        .and_then(|e| e.terminal_stream_id);
    assert_eq!(term_sid, Some(7777));

    serve_task.abort();
    follower_pm.stop().await.unwrap();
    for node in nodes {
        node.stop().await.unwrap();
    }

    TopicsAndAtgSummary {
        first_seq: bt1.token.provision_seq,
        reused_seq: bt2.token.provision_seq,
        binding_filters_after_changes,
        atg_a_wildcard: sa.used_wildcard,
        atg_b_wildcard: sb.used_wildcard,
        atg_c_wildcard: sc.used_wildcard,
        atg_a_again_wildcard: sa2.used_wildcard,
        atg_zero_threshold_wildcard: sz.used_wildcard,
        atg_zero_next_level_ok: s_next.used_wildcard,
        atg_terminal_stream_id: term_sid,
        atg_read_epoch: atg_page.read_epoch,
    }
}
