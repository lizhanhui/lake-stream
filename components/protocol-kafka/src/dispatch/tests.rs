use super::*;
use crate::codec::encode_kafka_response;
use kafka_protocol::messages::{
    AlterConfigsRequest, ApiKey, ApiVersionsResponse, IncrementalAlterConfigsRequest,
    InitProducerIdRequest, ResponseHeader,
};
use kafka_protocol::protocol::Decodable;

#[test]
fn kip511_api_versions_downgrades_to_v0_on_unsupported_version() {
    let (ver, resp) = api_versions::handle_api_versions(99);
    assert_eq!(ver, 0);
    assert_eq!(resp.error_code, crate::error_codes::UNSUPPORTED_VERSION);
    assert!(!resp.api_keys.is_empty());

    let framed = encode_kafka_response(7, 0, ver, &resp).unwrap();
    let mut body = framed.slice(4..);
    let hdr = ResponseHeader::decode(&mut body, 0).unwrap();
    assert_eq!(hdr.correlation_id, 7);
    let decoded = ApiVersionsResponse::decode(&mut body, 0).unwrap();
    assert_eq!(decoded.error_code, crate::error_codes::UNSUPPORTED_VERSION);
    assert_eq!(decoded.api_keys.len(), SUPPORTED_APIS.len());
}

#[test]
fn supported_api_versions_all_have_valid_header_versions() {
    for &(key, min_v, max_v) in SUPPORTED_APIS {
        for v in min_v..=max_v {
            let _ = key.request_header_version(v);
            let _ = key.response_header_version(v);
        }
    }
}

#[test]
fn init_producer_id_and_produce_wire_versions_round_trip() {
    use kafka_protocol::messages::{
        InitProducerIdResponse, ProduceResponse, ProducerId, TopicName,
        produce_response::{PartitionProduceResponse, TopicProduceResponse},
    };
    use kafka_protocol::protocol::{Encodable, StrBytes};

    for v in 0..=5i16 {
        let req = InitProducerIdRequest::default()
            .with_transactional_id(None)
            .with_transaction_timeout_ms(i32::MAX);
        let mut req_buf = bytes::BytesMut::new();
        req.encode(&mut req_buf, v).unwrap();
        let decoded_req = InitProducerIdRequest::decode(&mut req_buf.freeze(), v).unwrap();
        assert_eq!(decoded_req.transactional_id, None);

        let resp = InitProducerIdResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(0)
            .with_producer_id(ProducerId(1000))
            .with_producer_epoch(0);
        let framed = encode_kafka_response(
            11,
            ApiKey::InitProducerId.response_header_version(v),
            v,
            &resp,
        )
        .unwrap();
        let mut body = framed.slice(4..);
        let hdr =
            ResponseHeader::decode(&mut body, ApiKey::InitProducerId.response_header_version(v))
                .unwrap();
        assert_eq!(hdr.correlation_id, 11);
        let decoded = InitProducerIdResponse::decode(&mut body, v).unwrap();
        assert_eq!(decoded.producer_id, ProducerId(1000));
        assert_eq!(decoded.producer_epoch, 0);
    }

    for v in 3..=12i16 {
        let mut pr = PartitionProduceResponse::default()
            .with_index(0)
            .with_error_code(crate::error_codes::UNKNOWN_PRODUCER_ID)
            .with_base_offset(-1)
            .with_log_append_time_ms(-1);
        if v >= 5 {
            pr = pr.with_log_start_offset(42);
        }
        let resp = ProduceResponse::default()
            .with_throttle_time_ms(0)
            .with_responses(vec![
                TopicProduceResponse::default()
                    .with_name(TopicName(StrBytes::from_static_str("t")))
                    .with_partition_responses(vec![pr]),
            ]);
        let framed =
            encode_kafka_response(22, ApiKey::Produce.response_header_version(v), v, &resp)
                .unwrap();
        let mut body = framed.slice(4..);
        let hdr =
            ResponseHeader::decode(&mut body, ApiKey::Produce.response_header_version(v)).unwrap();
        assert_eq!(hdr.correlation_id, 22);
        let decoded = ProduceResponse::decode(&mut body, v).unwrap();
        assert_eq!(
            decoded.responses[0].partition_responses[0].error_code,
            crate::error_codes::UNKNOWN_PRODUCER_ID
        );
        if v >= 5 {
            assert_eq!(
                decoded.responses[0].partition_responses[0].log_start_offset,
                42
            );
        }
    }
}

#[test]
fn alter_and_incremental_alter_configs_wire_round_trip() {
    use kafka_protocol::messages::alter_configs_request::{
        AlterConfigsResource as LegacyRes, AlterableConfig as LegacyCfg,
    };
    use kafka_protocol::messages::incremental_alter_configs_request::{
        AlterConfigsResource as IncRes, AlterableConfig as IncCfg,
    };
    use kafka_protocol::protocol::{Encodable, StrBytes};

    for v in 0..=2i16 {
        let req = AlterConfigsRequest::default()
            .with_validate_only(false)
            .with_resources(vec![
                LegacyRes::default()
                    .with_resource_type(2)
                    .with_resource_name(StrBytes::from_static_str("iot.home"))
                    .with_configs(vec![
                        LegacyCfg::default()
                            .with_name(StrBytes::from_static_str("mqtt.bindings"))
                            .with_value(Some(StrBytes::from_static_str("home/+/temp,garage/#"))),
                    ]),
            ]);
        let mut buf = bytes::BytesMut::new();
        req.encode(&mut buf, v).unwrap();
        let dec = AlterConfigsRequest::decode(&mut buf.freeze(), v).unwrap();
        assert_eq!(dec.resources[0].resource_name.as_str(), "iot.home");
    }

    for v in 0..=1i16 {
        let req = IncrementalAlterConfigsRequest::default()
            .with_validate_only(false)
            .with_resources(vec![
                IncRes::default()
                    .with_resource_type(2)
                    .with_resource_name(StrBytes::from_static_str("iot.home"))
                    .with_configs(vec![
                        IncCfg::default()
                            .with_name(StrBytes::from_static_str("mqtt.bindings"))
                            .with_config_operation(2) // APPEND
                            .with_value(Some(StrBytes::from_static_str("garage/#"))),
                    ]),
            ]);
        let mut buf = bytes::BytesMut::new();
        req.encode(&mut buf, v).unwrap();
        let dec = IncrementalAlterConfigsRequest::decode(&mut buf.freeze(), v).unwrap();
        assert_eq!(dec.resources[0].configs[0].config_operation, 2);
    }
}
