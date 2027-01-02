use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use partition_api::broker::{
    BrokerCall, BrokerCaller, BrokerError, BrokerMutation, BrokerPolicy, BrokerPolicyResult,
    BrokerQuery, BrokerReply, BrokerResult, Peer, RenewOutcome,
};
use partition_api::control::{PmReply, PmRequest};
use partition_api::fb_codec::pm;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use uuid::Uuid;

use super::{BrokerClientError, BrokerMetadataClient};
use crate::Managers;

async fn spawn_persistent_mock_pm(
    handler: impl Fn(PmRequest) -> PmReply + Send + Sync + 'static,
) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_bg = Arc::clone(&accepts);
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        loop {
            let Ok((mut io, _)) = listener.accept().await else {
                break;
            };
            accepts_bg.fetch_add(1, Ordering::Relaxed);
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                while let Ok(len) = io.read_u32().await {
                    let mut buf = vec![0u8; len as usize];
                    if io.read_exact(&mut buf).await.is_err() {
                        break;
                    }
                    let req = pm::decode_control_request(&buf).unwrap();
                    let reply = h(req.request);
                    let encoded = pm::encode_control_reply(&reply);
                    if io.write_u32(encoded.len() as u32).await.is_err() {
                        break;
                    }
                    if io.write_all(&encoded).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (addr, accepts)
}

#[tokio::test]
async fn client_reuses_persistent_connection_and_preserves_retry_identity() {
    let seen_ids = Arc::new(std::sync::Mutex::new(Vec::<Uuid>::new()));
    let seen_bg = Arc::clone(&seen_ids);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_bg = Arc::clone(&calls);

    // Endpoint 1 returns Unavailable on first attempt, then Busy once, then succeeds.
    let (addr1, accepts1) = spawn_persistent_mock_pm(move |req| {
        let PmRequest::Broker { cluster, call } = req else {
            return PmReply::Unavailable;
        };
        assert_eq!(cluster, "c1");
        match call {
            BrokerCall::Query(BrokerQuery::GetBrokerPolicy) => PmReply::Broker(BrokerReply::Ok {
                result: BrokerResult::BrokerPolicy(BrokerPolicyResult {
                    policy: BrokerPolicy::default(),
                    now_ms: 1_700_000_000_000,
                    membership_epoch: 1,
                    kafka_epoch: 1,
                    ever_served_mqtt: false,
                }),
                replay: false,
            }),
            BrokerCall::Mutate(m) => {
                seen_bg.lock().unwrap().push(m.request_id);
                let n = calls_bg.fetch_add(1, Ordering::Relaxed);
                if n == 0 {
                    PmReply::Unavailable
                } else if n == 1 {
                    PmReply::Broker(BrokerReply::Rejected(BrokerError::Busy))
                } else {
                    PmReply::Broker(BrokerReply::Ok {
                        result: BrokerResult::Renew(RenewOutcome {
                            renewal_seq: 1,
                            committed_at_ms: 1_700_000_001_000,
                            membership_epoch: 1,
                            kafka_epoch: 1,
                        }),
                        replay: false,
                    })
                }
            }
            _ => PmReply::Unavailable,
        }
    })
    .await;

    let client = BrokerMetadataClient::new(Managers {
        cluster: "c1".into(),
        endpoints: vec!["127.0.0.1:1".into()],
        lifecycle_endpoints: vec![addr1],
    });

    let policy = client.get_policy().await.unwrap();
    assert_eq!(policy.policy.broker_ttl_ms, 10_000);
    let policy2 = client.get_policy().await.unwrap();
    assert_eq!(policy2.now_ms, 1_700_000_000_000);

    // Persistent pool reused the single TCP connection across both lifecycle queries!
    assert_eq!(accepts1.load(Ordering::Relaxed), 1);

    let req_id = Uuid::new_v4();
    let peer = Peer {
        broker_id: 1,
        incarnation_id: 10,
    };
    let (out, replay) = client
        .renew(req_id, 1_700_000_060_000, peer, 1)
        .await
        .unwrap();
    assert!(!replay);
    assert_eq!(out.renewal_seq, 1);

    let ids = seen_ids.lock().unwrap();
    assert_eq!(ids.len(), 3);
    assert!(ids.iter().all(|id| *id == req_id));
}

#[tokio::test]
async fn client_preserves_domain_rejections_without_retrying_or_collapsing_to_unavailable() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_bg = Arc::clone(&attempts);
    let (addr, _) = spawn_persistent_mock_pm(move |_req| {
        attempts_bg.fetch_add(1, Ordering::Relaxed);
        PmReply::Broker(BrokerReply::Rejected(BrokerError::Conflict {
            current_version: 7,
        }))
    })
    .await;

    let client = BrokerMetadataClient::new(Managers {
        cluster: "c1".into(),
        endpoints: vec!["127.0.0.1:1".into()],
        lifecycle_endpoints: vec![addr],
    });
    let err = client
        .mutate_with_identity(
            Uuid::new_v4(),
            1_700_000_060_000,
            BrokerCaller::Registered(Peer {
                broker_id: 1,
                incarnation_id: 2,
            }),
            BrokerMutation::Renew { seq: 1 },
            Some(Duration::from_secs(1)),
        )
        .await
        .unwrap_err();
    assert_eq!(
        err,
        BrokerClientError::Broker(BrokerError::Conflict { current_version: 7 })
    );
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
}
