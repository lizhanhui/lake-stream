use std::time::Instant;

use bytes::Bytes;
use tokio::sync::oneshot;

use super::types::{ERR_NONE, GroupEntry, GroupState, JoinProtocol, MemberState};

#[test]
fn group_entry_protocol_selection_and_rebalance() {
    let mut g = GroupEntry::new("g1".to_string(), 0, "consumer".to_string());
    let (tx1, mut rx1) = oneshot::channel();
    let (tx2, mut rx2) = oneshot::channel();
    let now = Instant::now();

    g.members.insert(
        "m1".to_string(),
        MemberState {
            member_id: "m1".to_string(),
            group_instance_id: None,
            client_id: "c1".to_string(),
            client_host: "127.0.0.1".to_string(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            protocols: vec![
                JoinProtocol {
                    name: "cooperative-sticky".to_string(),
                    metadata: Bytes::from_static(b"sub1"),
                },
                JoinProtocol {
                    name: "range".to_string(),
                    metadata: Bytes::from_static(b"sub1"),
                },
            ],
            assignment: Bytes::new(),
            last_heartbeat: now,
            awaiting_join: Some(tx1),
            awaiting_sync: None,
        },
    );
    g.members.insert(
        "m2".to_string(),
        MemberState {
            member_id: "m2".to_string(),
            group_instance_id: None,
            client_id: "c2".to_string(),
            client_host: "127.0.0.1".to_string(),
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            protocols: vec![JoinProtocol {
                name: "range".to_string(),
                metadata: Bytes::from_static(b"sub2"),
            }],
            assignment: Bytes::new(),
            last_heartbeat: now,
            awaiting_join: Some(tx2),
            awaiting_sync: None,
        },
    );

    assert!(g.all_members_joined());
    let completion = g.prepare_join_completion().unwrap();
    assert_eq!(completion.snapshot.generation_id, 1);
    assert_eq!(completion.snapshot.protocol_name, "range");
    assert_eq!(completion.snapshot.state, GroupState::CompletingRebalance);
    assert_eq!(completion.snapshot.leader_id, "m1");
    for (tx, out) in completion.deliveries {
        let _ = tx.send(out);
    }

    let out1 = rx1.try_recv().unwrap();
    let out2 = rx2.try_recv().unwrap();
    assert_eq!(out1.error_code, ERR_NONE);
    assert_eq!(out1.members.len(), 2); // leader receives member subscriptions
    assert_eq!(out2.error_code, ERR_NONE);
    assert!(out2.members.is_empty()); // follower receives empty list
}
