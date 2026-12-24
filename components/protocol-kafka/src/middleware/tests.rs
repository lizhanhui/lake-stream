//! Isolated unit tests for `protocol-kafka` `tower` middleware layers using mock `service_fn`s.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use broker_core::metrics::BrokerMetrics;
use broker_core::security::{
    AclOperation, AclResource, AclRule, AllowAnonymousAuthenticator, AuditOutcome, MemoryAuditSink,
    Principal, StaticAclAuthorizer,
};
use bytes::Bytes;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{
    ApiKey, CreateTopicsRequest, CreateTopicsResponse, FetchRequest, FetchResponse, GroupId,
    JoinGroupRequest, JoinGroupResponse, ProduceRequest, ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use tower::{ServiceBuilder, ServiceExt, service_fn};

use crate::envelope::{KafkaRequest, KafkaRequestBody, KafkaResponse, KafkaResponseBody};
use crate::error_codes;

use super::{AuditLayer, AuthnLayer, AuthzLayer, MetricsLayer, TraceLayer};

fn make_req(api_key: ApiKey, api_version: i16, body: KafkaRequestBody) -> KafkaRequest {
    KafkaRequest {
        api_key,
        api_version,
        correlation_id: 42,
        resp_hdr_ver: api_key.response_header_version(api_version),
        client_id: Some(StrBytes::from_static_str("unit-client")),
        client_host: Arc::from("127.0.0.1"),
        principal: Principal::anonymous(),
        allow_forward: false,
        fetch_rotation: 0,
        produce_gate: None,
        raw_original: Bytes::new(),
        body,
    }
}

#[tokio::test]
async fn metrics_and_trace_layers_record_request_and_error_code() {
    let metrics = Arc::new(BrokerMetrics::default());
    let svc = ServiceBuilder::new()
        .layer(TraceLayer::new())
        .layer(MetricsLayer::new(metrics.clone()))
        .service(service_fn(|req: KafkaRequest| async move {
            Ok::<_, crate::errors::KafkaError>(KafkaResponse::from_body(
                &req,
                KafkaResponseBody::JoinGroup(
                    JoinGroupResponse::default().with_error_code(error_codes::NOT_COORDINATOR),
                ),
            ))
        }));

    let req = make_req(
        ApiKey::JoinGroup,
        5,
        KafkaRequestBody::JoinGroup(
            JoinGroupRequest::default().with_group_id(GroupId(StrBytes::from_static_str("g1"))),
        ),
    );
    let resp = svc.oneshot(req).await.expect("service ok");
    assert_eq!(resp.sample_error_code, error_codes::NOT_COORDINATOR);
    assert_eq!(metrics.kafka_requests_total.load(Ordering::Relaxed), 1);
    let prom = metrics.render_prometheus();
    assert!(prom.contains("api=\"JoinGroup\""));
    assert!(prom.contains("code=\"16\""));
}

#[tokio::test]
async fn authn_layer_rejects_anonymous_when_disabled_and_records_audit() {
    let audit = Arc::new(MemoryAuditSink::new());
    let authn = Arc::new(AllowAnonymousAuthenticator::new(false));

    let svc = ServiceBuilder::new()
        .layer(AuthnLayer::new(authn, audit.clone()))
        .service(service_fn(|req: KafkaRequest| async move {
            Ok::<_, crate::errors::KafkaError>(KafkaResponse::from_body(
                &req,
                KafkaResponseBody::JoinGroup(JoinGroupResponse::default()),
            ))
        }));

    // ApiVersions always passes bootstrap even when anonymous is disabled.
    let av_resp = svc
        .clone()
        .oneshot(make_req(
            ApiKey::ApiVersions,
            3,
            KafkaRequestBody::ApiVersions,
        ))
        .await
        .expect("api versions allowed");
    assert_eq!(av_resp.sample_error_code, 0);

    // Non-bootstrap requests are rejected with SASL_AUTHENTICATION_FAILED (58) + audit event.
    let denied = svc
        .oneshot(make_req(
            ApiKey::JoinGroup,
            5,
            KafkaRequestBody::JoinGroup(
                JoinGroupRequest::default().with_group_id(GroupId(StrBytes::from_static_str("g1"))),
            ),
        ))
        .await
        .expect("denied response");
    assert_eq!(
        denied.sample_error_code,
        error_codes::SASL_AUTHENTICATION_FAILED
    );
    let events = audit.snapshot();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].outcome, AuditOutcome::Denied);
    assert_eq!(
        events[0].error_code,
        error_codes::SASL_AUTHENTICATION_FAILED
    );
}

#[tokio::test]
async fn authz_layer_handles_partial_multi_topic_produce_and_fetch_with_audit() {
    let audit = Arc::new(MemoryAuditSink::new());
    let authz = Arc::new(StaticAclAuthorizer::new(
        true,
        vec![
            AclRule::deny(
                None::<String>,
                AclOperation::Write,
                AclResource::mqtt_topic("home/secret"),
            ),
            AclRule::deny(
                None::<String>,
                AclOperation::Read,
                AclResource::mqtt_topic("home/secret"),
            ),
        ],
    ));

    let produce_svc = ServiceBuilder::new()
        .layer(AuditLayer::new(audit.clone()))
        .layer(AuthzLayer::with_authorizer(authz.clone()))
        .service(service_fn(|req: KafkaRequest| async move {
            let KafkaRequestBody::Produce(p) = &req.body else {
                unreachable!()
            };
            // Inner handler must only receive authorized topics!
            assert_eq!(p.topic_data.len(), 1);
            assert_eq!(p.topic_data[0].name.0.as_str(), "home.public");
            let ok_topic = TopicProduceResponse::default()
                .with_name(p.topic_data[0].name.clone())
                .with_partition_responses(vec![
                    PartitionProduceResponse::default()
                        .with_index(0)
                        .with_error_code(0)
                        .with_base_offset(7),
                ]);
            Ok::<_, crate::errors::KafkaError>(KafkaResponse::from_body(
                &req,
                KafkaResponseBody::Produce(
                    ProduceResponse::default().with_responses(vec![ok_topic]),
                ),
            ))
        }));

    let produce_req = ProduceRequest::default()
        .with_acks(-1)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str("home.secret")))
                .with_partition_data(vec![PartitionProduceData::default().with_index(0)]),
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str("home.public")))
                .with_partition_data(vec![PartitionProduceData::default().with_index(0)]),
        ]);

    let resp = produce_svc
        .oneshot(make_req(
            ApiKey::Produce,
            9,
            KafkaRequestBody::Produce(produce_req),
        ))
        .await
        .expect("partial produce");
    assert_eq!(
        resp.sample_error_code,
        error_codes::TOPIC_AUTHORIZATION_FAILED
    );
    let KafkaResponseBody::Produce(pr) = resp.body else {
        panic!("expected ProduceResponse");
    };
    assert_eq!(pr.responses.len(), 2);
    assert_eq!(pr.responses[0].name.0.as_str(), "home.secret");
    assert_eq!(
        pr.responses[0].partition_responses[0].error_code,
        error_codes::TOPIC_AUTHORIZATION_FAILED
    );
    assert_eq!(pr.responses[1].name.0.as_str(), "home.public");
    assert_eq!(pr.responses[1].partition_responses[0].error_code, 0);
    assert_eq!(pr.responses[1].partition_responses[0].base_offset, 7);

    // Fetch partial authorization preserves original order as well.
    let fetch_svc = ServiceBuilder::new()
        .layer(AuthzLayer::with_authorizer(authz))
        .service(service_fn(|req: KafkaRequest| async move {
            let KafkaRequestBody::Fetch(f) = &req.body else {
                unreachable!()
            };
            assert_eq!(f.topics.len(), 1);
            assert_eq!(f.topics[0].topic.0.as_str(), "home.public");
            let ok_topic = FetchableTopicResponse::default()
                .with_topic(f.topics[0].topic.clone())
                .with_partitions(vec![
                    PartitionData::default()
                        .with_partition_index(0)
                        .with_error_code(0)
                        .with_high_watermark(10),
                ]);
            Ok::<_, crate::errors::KafkaError>(KafkaResponse::from_body(
                &req,
                KafkaResponseBody::Fetch(FetchResponse::default().with_responses(vec![ok_topic])),
            ))
        }));

    let fetch_req = FetchRequest::default().with_topics(vec![
        FetchTopic::default()
            .with_topic(TopicName(StrBytes::from_static_str("home.public")))
            .with_partitions(vec![FetchPartition::default().with_partition(0)]),
        FetchTopic::default()
            .with_topic(TopicName(StrBytes::from_static_str("home.secret")))
            .with_partitions(vec![FetchPartition::default().with_partition(0)]),
    ]);
    let fresp = fetch_svc
        .oneshot(make_req(
            ApiKey::Fetch,
            12,
            KafkaRequestBody::Fetch(fetch_req),
        ))
        .await
        .expect("partial fetch");
    let KafkaResponseBody::Fetch(fr) = fresp.body else {
        panic!("expected FetchResponse");
    };
    assert_eq!(fr.responses.len(), 2);
    assert_eq!(fr.responses[0].partitions[0].error_code, 0);
    assert_eq!(
        fr.responses[1].partitions[0].error_code,
        error_codes::TOPIC_AUTHORIZATION_FAILED
    );

    // AuditLayer captured the Produce denial!
    let events = audit.snapshot();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].action, "Produce");
    assert_eq!(events[0].outcome, AuditOutcome::Denied);
    assert_eq!(
        events[0].error_code,
        error_codes::TOPIC_AUTHORIZATION_FAILED
    );
}

#[tokio::test]
async fn audit_layer_records_allowed_admin_mutations() {
    let audit = Arc::new(MemoryAuditSink::new());
    let svc = ServiceBuilder::new()
        .layer(AuditLayer::new(audit.clone()))
        .service(service_fn(|req: KafkaRequest| async move {
            Ok::<_, crate::errors::KafkaError>(KafkaResponse::from_body(
                &req,
                KafkaResponseBody::CreateTopics(CreateTopicsResponse::default().with_topics(vec![
                    CreatableTopicResult::default()
                        .with_name(TopicName(StrBytes::from_static_str("orders.v1")))
                        .with_error_code(0),
                ])),
            ))
        }));

    let req = make_req(
        ApiKey::CreateTopics,
        5,
        KafkaRequestBody::CreateTopics(CreateTopicsRequest::default().with_topics(vec![
            CreatableTopic::default().with_name(TopicName(StrBytes::from_static_str("orders.v1"))),
        ])),
    );
    let resp = svc.oneshot(req).await.expect("create ok");
    assert_eq!(resp.sample_error_code, 0);

    let events = audit.snapshot();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].action, "CreateTopics");
    assert_eq!(events[0].resource, "topics:[orders.v1]");
    assert_eq!(events[0].outcome, AuditOutcome::Allowed);
}
