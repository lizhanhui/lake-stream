use std::sync::Arc;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::security::{
    AllowAllAuthorizer, AllowAnonymousAuthenticator, NoopAuditSink, ScramSha256Authenticator,
    SecurityServices,
};
use bytes::{BufMut, Bytes, BytesMut};
use common::types::StorageClass;
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{
    AuthPacket, ConnectPacket, MqttFrameReader, Packet, ProtocolVersion, PublishPacket,
    PublishProperties, QoS, SubscribeFilter, SubscribePacket, WillMessage, encode::encode_packet,
    reason, write_packet,
};
use protocol_mqtt::server::MqttExtraListeners;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serial_test::serial;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::{connect_v5, scram_client_final};
use crate::helpers::{RawMqttClient, UnifiedTestCluster, test_will};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn v5_enhanced_auth_scram_reauth_outbound_aliases_policy_redirection_sys_and_shared_hydration()
 {
    let scram = Arc::new(
        ScramSha256Authenticator::new()
            .with_iterations(64)
            .with_user("alice", b"s3cr3t".to_vec()),
    );
    let security = SecurityServices::with_enhanced_authenticator(
        Arc::new(AllowAnonymousAuthenticator::new(true)),
        scram,
        Arc::new(AllowAllAuthorizer),
        Arc::new(NoopAuditSink),
    );
    let cluster = UnifiedTestCluster::start_with_security(1, vec![100, 10], security).await;
    let b1 = cluster.broker(0);

    // 1. Unsupported Authentication Method -> CONNACK(0x8C BAD_AUTHENTICATION_METHOD).
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        c.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "bad-auth-method".into(),
            auth_method: Some("GSSAPI".into()),
            ..Default::default()
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::ConnAck(ca)) => {
                assert_eq!(ca.reason_code, reason::BAD_AUTHENTICATION_METHOD);
            }
            other => panic!("expected CONNACK(0x8C), got {other:?}"),
        }
    }

    // 2. Full SCRAM-SHA-256 Enhanced Auth + §4.12.1 Re-authentication + Outbound Topic Aliases!
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        let client_first_bare = "n=alice,r=clientnonce123";
        let client_first = format!("n,,{client_first_bare}");
        c.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "scram-alice".into(),
            topic_alias_maximum: 2,
            auth_method: Some("SCRAM-SHA-256".into()),
            auth_data: Some(Bytes::from(client_first.into_bytes())),
            ..Default::default()
        }))
        .await;

        let server_first = match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Auth(a)) => {
                assert_eq!(a.reason_code, reason::CONTINUE_AUTHENTICATION);
                assert_eq!(a.auth_method.as_deref(), Some("SCRAM-SHA-256"));
                String::from_utf8(a.auth_data.unwrap().to_vec()).unwrap()
            }
            other => panic!("expected AUTH(0x18), got {other:?}"),
        };
        let (client_final, expected_v) =
            scram_client_final(b"s3cr3t", client_first_bare, &server_first);
        c.send(&Packet::Auth(AuthPacket {
            reason_code: reason::CONTINUE_AUTHENTICATION,
            auth_method: Some("SCRAM-SHA-256".into()),
            auth_data: Some(Bytes::from(client_final.into_bytes())),
            ..Default::default()
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::ConnAck(ca)) => {
                assert_eq!(ca.reason_code, reason::SUCCESS);
                assert_eq!(ca.auth_method.as_deref(), Some("SCRAM-SHA-256"));
                assert_eq!(
                    ca.auth_data.as_deref(),
                    Some(expected_v.as_bytes()),
                    "server-final SCRAM signature must match"
                );
            }
            other => panic!("expected CONNACK(0x00), got {other:?}"),
        }

        // Re-authentication (§4.12.1) with AUTH(0x19).
        let re_bare = "n=alice,r=reauthnonce999";
        c.send(&Packet::Auth(AuthPacket {
            reason_code: reason::RE_AUTHENTICATE,
            auth_method: Some("SCRAM-SHA-256".into()),
            auth_data: Some(Bytes::from(format!("n,,{re_bare}").into_bytes())),
            ..Default::default()
        }))
        .await;
        let re_server_first = match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Auth(a)) => {
                assert_eq!(a.reason_code, reason::CONTINUE_AUTHENTICATION);
                String::from_utf8(a.auth_data.unwrap().to_vec()).unwrap()
            }
            other => panic!("expected re-auth AUTH(0x18), got {other:?}"),
        };
        let (re_final, re_expected_v) = scram_client_final(b"s3cr3t", re_bare, &re_server_first);
        c.send(&Packet::Auth(AuthPacket {
            reason_code: reason::CONTINUE_AUTHENTICATION,
            auth_method: Some("SCRAM-SHA-256".into()),
            auth_data: Some(Bytes::from(re_final.into_bytes())),
            ..Default::default()
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Auth(a)) => {
                assert_eq!(a.reason_code, reason::SUCCESS);
                assert_eq!(a.auth_data.as_deref(), Some(re_expected_v.as_bytes()));
            }
            other => panic!("expected re-auth AUTH(0x00), got {other:?}"),
        }

        // Outbound Server-to-Client Topic Aliases (§3.3.2.3.4):
        c.send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "alias/#".into(),
                max_qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
        let _ = c.recv(Duration::from_secs(3)).await;

        for payload in [&b"first"[..], &b"second"[..]] {
            c.send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtMostOnce,
                retain: false,
                topic: "alias/one".into(),
                packet_id: None,
                payload: Bytes::copy_from_slice(payload),
                properties: PublishProperties::default(),
            }))
            .await;
        }
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert_eq!(p.topic, "alias/one");
                assert_eq!(p.properties.topic_alias, Some(1));
            }
            other => panic!("expected first aliased PUBLISH, got {other:?}"),
        }
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert_eq!(
                    p.topic, "",
                    "second delivery should omit topic name via alias"
                );
                assert_eq!(p.properties.topic_alias, Some(1));
            }
            other => panic!("expected second aliased PUBLISH, got {other:?}"),
        }
    }

    // 3. Policy/Capability Controls + Server Receive Maximum + $SYS telemetry + $share hydration:
    //    Subscribe `$share/pool/jobs/#` on b1 and flush its PS-KV route checkpoint, then spin up a
    //    restricted Broker 2 that hydrates `$share` from PS-KV/mesh AND enforces policy caps + $SYS!
    let mut sh_sub = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    sh_sub.send(&connect_v5("share-worker-1", true, 0)).await;
    let _ = sh_sub.recv(Duration::from_secs(3)).await;
    sh_sub
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "$share/pool/jobs/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    let _ = sh_sub.recv(Duration::from_secs(3)).await;
    b1.mqtt.local_subs().flush_route_deltas().await;

    // Spin up Broker 2 with strict policy caps + $SYS interval = 1s.
    let b2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b2_port = b2_listener.local_addr().unwrap().port();
    let b2_cfg = BrokerConfig {
        broker_id: 2,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        mqtt_port: b2_port,
        mesh_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![cluster.sm_addr.clone()],
        heartbeat_interval_ms: 400,
        default_replication_factor: 2,
        default_storage_class: StorageClass::Memory.as_u8(),
        mqtt_default_receive_maximum: 1,
        mqtt_server_keep_alive_secs: Some(45),
        mqtt_max_session_expiry_secs: Some(120),
        mqtt_max_qos: 1,
        mqtt_retain_available: false,
        partition: cluster.partition_config(),
        mqtt_wildcard_sub_available: true,
        mqtt_sub_id_available: false,
        mqtt_shared_sub_available: false,
        mqtt_response_information: Some("reply/".into()),
        mqtt_validate_utf8_payload: true,
        mqtt_sys_topic_interval_secs: 1,
        ..Default::default()
    };
    let b2_ctx = BrokerContext::start(
        b2_cfg,
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: b2_port,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    let b2_mqtt = MqttServer::start_with_context(b2_listener, b2_ctx.clone())
        .await
        .unwrap();

    // Retain availability does not opt a serving broker out of Will storage.
    let mut c = RawMqttClient::connect_will(
        b2_mqtt.addr(),
        "no-retain-will",
        test_will("policy/allowed", b"ok"),
    )
    .await;
    let id = b1.armed_will("no-retain-will").await;
    for (qos, retain, expected) in [
        (QoS::ExactlyOnce, false, reason::QOS_NOT_SUPPORTED),
        (QoS::AtLeastOnce, true, reason::RETAIN_NOT_SUPPORTED),
    ] {
        let mut denied = RawMqttClient::connect_tcp(b2_mqtt.addr(), ProtocolVersion::V5).await;
        denied
            .send(&Packet::Connect(ConnectPacket {
                client_id: "no-retain-will".into(),
                will: Some(WillMessage {
                    qos,
                    retain,
                    ..test_will("policy/denied", b"no")
                }),
                ..Default::default()
            }))
            .await;
        assert!(
            matches!(denied.recv(Duration::from_secs(3)).await, Some(Packet::ConnAck(a)) if a.reason_code == expected)
        );
        assert_eq!(b1.armed_will("no-retain-will").await, id);
    }
    c.send(&Packet::Disconnect(Default::default())).await;
    b1.wait_will_removed("no-retain-will", id).await;

    // Verify Broker 2 hydrated `$share/pool/jobs/#` on startup!
    assert!(
        !b2_ctx
            .sub_router
            .match_shared_targets("jobs/task-1")
            .is_empty(),
        "newly started broker must hydrate $share weights from PS-KV/mesh route checkpoints"
    );

    // Verify Broker 2 CONNACK policy caps, Response Info, capability rejections, UTF-8 check, & $SYS!
    let mut c2 = RawMqttClient::connect_tcp(b2_mqtt.addr(), ProtocolVersion::V5).await;
    c2.send(&Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: "policy-client".into(),
        keep_alive: 120,
        session_expiry_interval: 9999,
        request_response_information: true,
        ..Default::default()
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => {
            assert_eq!(ca.server_keep_alive, Some(45));
            assert_eq!(ca.session_expiry_interval, Some(120));
            assert_eq!(ca.maximum_qos, Some(1));
            assert_eq!(ca.response_information.as_deref(), Some("reply/"));
            assert!(!ca.retain_available);
            assert!(!ca.subscription_identifiers_available);
            assert!(!ca.shared_subscription_available);
        }
        other => panic!("expected policy CONNACK, got {other:?}"),
    }
    // Verify a client requesting a shorter Keep Alive (10s <= 45s cap) is NOT overridden upward.
    {
        let mut short_ka = RawMqttClient::connect_tcp(b2_mqtt.addr(), ProtocolVersion::V5).await;
        short_ka
            .send(&Packet::Connect(ConnectPacket {
                version: ProtocolVersion::V5,
                client_id: "short-keepalive-client".into(),
                keep_alive: 10,
                ..Default::default()
            }))
            .await;
        match short_ka.recv(Duration::from_secs(3)).await {
            Some(Packet::ConnAck(ca)) => {
                assert_eq!(ca.server_keep_alive, None);
            }
            other => panic!("expected short-keepalive CONNACK, got {other:?}"),
        }
    }
    // Subscription Identifier rejected with 0xA1.
    c2.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: Some(5),
        filters: vec![SubscribeFilter {
            filter: "x/y".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::SubAck(sa)) => {
            assert_eq!(
                sa.reason_codes,
                vec![reason::SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED]
            );
        }
        other => panic!("expected SubAck(0xA1), got {other:?}"),
    }
    // Shared subscription rejected with 0x9E.
    c2.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 2,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "$share/g/x".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::SubAck(sa)) => {
            assert_eq!(
                sa.reason_codes,
                vec![reason::SHARED_SUBSCRIPTIONS_NOT_SUPPORTED]
            );
        }
        other => panic!("expected SubAck(0x9E), got {other:?}"),
    }
    // Invalid UTF-8 payload with PFI=1 rejected with 0x99.
    c2.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "utf8/test".into(),
        packet_id: Some(3),
        payload: Bytes::from_static(&[0xFF, 0xFE]),
        properties: PublishProperties {
            payload_format_indicator: Some(1),
            ..Default::default()
        },
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::PubAck(a)) => assert_eq!(a.reason_code, reason::PAYLOAD_FORMAT_INVALID),
        other => panic!("expected PubAck(0x99), got {other:?}"),
    }
    // Subscribe to $SYS/broker/# and receive periodic telemetry!
    c2.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 4,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "$SYS/broker/#".into(),
            max_qos: QoS::AtMostOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    let _ = c2.recv(Duration::from_secs(3)).await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => assert!(p.topic.starts_with("$SYS/broker/")),
        other => panic!("expected $SYS/broker/* telemetry publish, got {other:?}"),
    }
    // PUBLISH QoS 2 when max_qos=1 -> DISCONNECT(0x9B) (drain any remaining queued $SYS publishes).
    c2.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::ExactlyOnce,
        retain: false,
        topic: "too/high".into(),
        packet_id: Some(5),
        payload: Bytes::from_static(b"q2"),
        properties: PublishProperties::default(),
    }))
    .await;
    loop {
        match c2.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) if p.topic.starts_with("$SYS/broker/") => continue,
            Some(Packet::Disconnect(d)) => {
                assert_eq!(d.reason_code, reason::QOS_NOT_SUPPORTED);
                break;
            }
            other => panic!("expected DISCONNECT(0x9B), got {other:?}"),
        }
    }

    // 4. Server Redirection (`mqtt_server_reference` -> CONNACK 0x9C Use another server).
    // Redirect-only listeners still run the shared partition runtime and do not require an MQTT table.
    let b3_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b3_port = b3_listener.local_addr().unwrap().port();
    let b3_cfg = BrokerConfig {
        broker_id: 3,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        mqtt_port: b3_port,
        mesh_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![cluster.sm_addr.clone()],
        heartbeat_interval_ms: 400,
        mqtt_retained_table_id: 99,
        mqtt_server_reference: Some("broker-2.example.com:1883".into()),
        partition: cluster.partition_config(),
        ..Default::default()
    };
    let b3_ctx = BrokerContext::start(
        b3_cfg,
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: b3_port,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    let b3_mqtt = MqttServer::start_with_context(b3_listener, b3_ctx.clone())
        .await
        .unwrap();
    let mut redir_c = RawMqttClient::connect_tcp(b3_mqtt.addr(), ProtocolVersion::V5).await;
    redir_c.send(&connect_v5("redir-client", true, 0)).await;
    match redir_c.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => {
            assert_eq!(ca.reason_code, reason::USE_ANOTHER_SERVER);
            assert_eq!(
                ca.server_reference.as_deref(),
                Some("broker-2.example.com:1883")
            );
        }
        other => panic!("expected redirect CONNACK(0x9C), got {other:?}"),
    }

    b3_mqtt.stop().await;
    b3_ctx.stop().await;

    // Starting BrokerContext without partition config fails fast; a serving MQTT node with a
    // missing configured table has no redirect exemption even with retained disabled.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    assert!(
        BrokerContext::start(
            BrokerConfig {
                broker_id: 4,
                mqtt_port: port,
                kafka_port: 0,
                health_port: 0,
                mesh_port: 0,
                stream_manager_addrs: vec![cluster.sm_addr.clone()],
                ..Default::default()
            },
            BoundBrokerPorts {
                mqtt_port: port,
                kafka_port: 0,
                mesh_port: 0,
            },
        )
        .await
        .is_err()
    );
    let missing_table = BrokerContext::start(
        BrokerConfig {
            broker_id: 4,
            mqtt_port: port,
            kafka_port: 0,
            health_port: 0,
            mesh_port: 0,
            mqtt_retain_available: false,
            mqtt_retained_table_id: 99,
            stream_manager_addrs: vec![cluster.sm_addr.clone()],
            heartbeat_interval_ms: 400,
            partition: cluster.partition_config(),
            ..Default::default()
        },
        BoundBrokerPorts {
            mqtt_port: port,
            kafka_port: 0,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    assert!(
        MqttServer::start_with_context(listener, missing_table.clone())
            .await
            .is_err()
    );
    missing_table.stop().await;
    b2_mqtt.stop().await;
    b2_ctx.stop().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn mqtt_tls_mtls_websocket_and_wss_transports() {
    let cluster = UnifiedTestCluster::start(1, vec![100, 10]).await;

    // Generate ephemeral CA + server + client certificates in /tmp using openssl.
    let tmp_dir = std::env::temp_dir().join(format!("ls-mqtt-tls-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let ca_key = tmp_dir.join("ca.key");
    let ca_crt = tmp_dir.join("ca.crt");
    let srv_key = tmp_dir.join("server.key");
    let srv_csr = tmp_dir.join("server.csr");
    let srv_crt = tmp_dir.join("server.crt");
    let srv_ext = tmp_dir.join("server.ext");
    let cli_key = tmp_dir.join("client.key");
    let cli_csr = tmp_dir.join("client.csr");
    let cli_crt = tmp_dir.join("client.crt");

    let cli_ext = tmp_dir.join("client.ext");
    std::fs::write(
        &srv_ext,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();
    std::fs::write(
        &cli_ext,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n",
    )
    .unwrap();

    let run_openssl = |args: &[&str]| {
        let out = std::process::Command::new("openssl")
            .args(args)
            .output()
            .expect("run openssl");
        assert!(
            out.status.success(),
            "openssl {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_crt.to_str().unwrap(),
        "-days",
        "1",
        "-subj",
        "/CN=LakeStreamTestCA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);
    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        srv_key.to_str().unwrap(),
        "-out",
        srv_csr.to_str().unwrap(),
        "-subj",
        "/CN=localhost",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        srv_csr.to_str().unwrap(),
        "-CA",
        ca_crt.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        srv_crt.to_str().unwrap(),
        "-days",
        "1",
        "-extfile",
        srv_ext.to_str().unwrap(),
    ]);
    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        cli_key.to_str().unwrap(),
        "-out",
        cli_csr.to_str().unwrap(),
        "-subj",
        "/CN=iot-device-7",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        cli_csr.to_str().unwrap(),
        "-CA",
        ca_crt.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        cli_crt.to_str().unwrap(),
        "-days",
        "1",
        "-extfile",
        cli_ext.to_str().unwrap(),
    ]);

    // Verify BrokerConfig transport default logic:
    // WS defaults to port 80 disabled; WSS defaults to port 443 auto-enabled when certs set.
    let default_cfg = BrokerConfig::default();
    assert_eq!(default_cfg.mqtt_ws_port, 80);
    assert!(!default_cfg.mqtt_ws_active());
    assert_eq!(default_cfg.mqtt_wss_port, 443);
    assert!(!default_cfg.mqtt_wss_active());
    assert!(!default_cfg.mqtt_tls_active());

    let tcp_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wss_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_port = tcp_l.local_addr().unwrap().port();
    let tls_port = tls_l.local_addr().unwrap().port();
    let ws_port = ws_l.local_addr().unwrap().port();
    let wss_port = wss_l.local_addr().unwrap().port();

    let cfg = BrokerConfig {
        broker_id: 2,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        mqtt_port: tcp_port,
        mqtt_tls_port: tls_port,
        mqtt_tls_cert_path: Some(srv_crt.to_str().unwrap().to_string()),
        mqtt_tls_key_path: Some(srv_key.to_str().unwrap().to_string()),
        mqtt_tls_ca_path: Some(ca_crt.to_str().unwrap().to_string()),
        mqtt_tls_require_client_cert: true,
        mqtt_ws_enabled: true,
        mqtt_ws_port: ws_port,
        mqtt_wss_port: wss_port,
        mesh_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![cluster.sm_addr.clone()],
        heartbeat_interval_ms: 400,
        partition: cluster.partition_config(),
        ..Default::default()
    };
    assert!(cfg.mqtt_tls_active());
    assert!(cfg.mqtt_ws_active());
    assert!(cfg.mqtt_wss_active());

    let ctx = BrokerContext::start(
        cfg,
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: tcp_port,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    let mqtt = MqttServer::start_with_listeners(
        tcp_l,
        MqttExtraListeners {
            tls: Some(tls_l),
            ws: Some(ws_l),
            wss: Some(wss_l),
        },
        ctx.clone(),
    )
    .await
    .unwrap();

    // Build rustls mTLS client connector.
    let mut roots = rustls::RootCertStore::empty();
    for c in CertificateDer::pem_file_iter(&ca_crt).unwrap() {
        roots.add(c.unwrap()).unwrap();
    }
    let client_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&cli_crt)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let client_key = PrivateKeyDer::from_pem_file(&cli_key).unwrap();
    let client_tls_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_client_auth_cert(client_certs, client_key)
    .unwrap();
    let tls_connector = tokio_rustls::TlsConnector::from(Arc::new(client_tls_cfg));

    // 1. mTLS (`mqtts://`) round-trip.
    {
        let tcp = TcpStream::connect(mqtt.tls_addr().unwrap()).await.unwrap();
        let mut tls = tls_connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        write_packet(
            &mut tls,
            ProtocolVersion::V5,
            &connect_v5("mtls-cli", true, 0),
        )
        .await
        .unwrap();
        let mut fr = MqttFrameReader::new(65536);
        let pkt = loop {
            if let Some(p) = fr.try_decode(Some(ProtocolVersion::V5)).unwrap() {
                break p;
            }
            assert!(fr.read_more(&mut tls).await.unwrap() > 0);
        };
        assert!(matches!(pkt, Packet::ConnAck(ca) if ca.reason_code == reason::SUCCESS));
        write_packet(&mut tls, ProtocolVersion::V5, &Packet::PingReq)
            .await
            .unwrap();
        let pong = loop {
            if let Some(p) = fr.try_decode(Some(ProtocolVersion::V5)).unwrap() {
                break p;
            }
            assert!(fr.read_more(&mut tls).await.unwrap() > 0);
        };
        assert_eq!(pong, Packet::PingResp);
    }

    // 2. WebSocket (`ws://`): reject missing `mqtt` subprotocol ([MQTT-6.0.0-3]).
    {
        let mut s = TcpStream::connect(mqtt.ws_addr().unwrap()).await.unwrap();
        s.write_all(
            b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n\
              Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
              Sec-WebSocket-Version: 13\r\n\r\n",
        )
        .await
        .unwrap();
        let mut buf = [0u8; 256];
        let n = s.read(&mut buf).await.unwrap();
        let resp = std::str::from_utf8(&buf[..n]).unwrap();
        assert!(resp.starts_with("HTTP/1.1 400"), "got: {resp}");
    }

    // 3. WebSocket (`ws://`): valid handshake + split MQTT CONNECT across 2 binary frames
    //    ([MQTT-6.0.0-2], [MQTT-6.0.0-4]) + non-binary Text frame triggers close ([MQTT-6.0.0-1]).
    {
        let mut s = TcpStream::connect(mqtt.ws_addr().unwrap()).await.unwrap();
        s.write_all(
            b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n\
              Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
              Sec-WebSocket-Protocol: mqtt\r\nSec-WebSocket-Version: 13\r\n\r\n",
        )
        .await
        .unwrap();
        let mut hdr = Vec::new();
        let mut byte = [0u8; 1];
        while !hdr.ends_with(b"\r\n\r\n") {
            s.read_exact(&mut byte).await.unwrap();
            hdr.push(byte[0]);
        }
        let hdr_str = std::str::from_utf8(&hdr).unwrap();
        assert!(hdr_str.starts_with("HTTP/1.1 101"), "got: {hdr_str}");
        assert!(hdr_str.contains("Sec-WebSocket-Protocol: mqtt"));

        let mut connect_raw = BytesMut::new();
        encode_packet(
            ProtocolVersion::V5,
            &connect_v5("ws-split-cli", true, 0),
            &mut connect_raw,
        );
        let mid = connect_raw.len() / 2;
        // Send masked client binary frame #1 (first half of CONNECT) & frame #2 (second half).
        for chunk in [&connect_raw[..mid], &connect_raw[mid..]] {
            let mut ws_frame = BytesMut::new();
            ws_frame.put_u8(0x82); // FIN + Binary
            ws_frame.put_u8(0x80 | (chunk.len() as u8)); // MASKED
            let mask = [0x11, 0x22, 0x33, 0x44];
            ws_frame.extend_from_slice(&mask);
            for (i, &b) in chunk.iter().enumerate() {
                ws_frame.put_u8(b ^ mask[i & 3]);
            }
            s.write_all(&ws_frame).await.unwrap();
        }
        // Read server unmasked binary WebSocket frame carrying CONNACK!
        let mut fhdr = [0u8; 2];
        s.read_exact(&mut fhdr).await.unwrap();
        assert_eq!(fhdr[0], 0x82, "server MUST send MQTT over binary WS frame");
        let flen = (fhdr[1] & 0x7F) as usize;
        let mut fpayload = vec![0u8; flen];
        s.read_exact(&mut fpayload).await.unwrap();
        let mut fr = MqttFrameReader::new(65536);
        fr.try_decode(Some(ProtocolVersion::V5)).unwrap();
        let mut fr_check = MqttFrameReader::new(65536);
        let mut cursor = std::io::Cursor::new(fpayload);
        let _ = fr_check.read_more(&mut cursor).await.unwrap();
        assert!(matches!(
            fr_check.try_decode(Some(ProtocolVersion::V5)).unwrap(),
            Some(Packet::ConnAck(ca)) if ca.reason_code == reason::SUCCESS
        ));

        // Send a masked Text frame (opcode 0x01) -> server MUST close connection ([MQTT-6.0.0-1])!
        let text_frame = [
            0x81u8,
            0x82,
            0xAA,
            0xBB,
            0xCC,
            0xDD,
            b'h' ^ 0xAA,
            b'i' ^ 0xBB,
        ];
        s.write_all(&text_frame).await.unwrap();
        let mut probe = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(2), s.read(&mut probe))
            .await
            .expect("server must close promptly on Text WS frame")
            .unwrap_or(0);
        assert_eq!(n, 0, "Text WebSocket frame must cause EOF/close");
    }

    // 4. WebSocket over TLS (`wss://`) handshake + CONNECT/PINGRESP.
    {
        let tcp = TcpStream::connect(mqtt.wss_addr().unwrap()).await.unwrap();
        let mut tls = tls_connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        tls.write_all(
            b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n\
              Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
              Sec-WebSocket-Protocol: mqtt\r\nSec-WebSocket-Version: 13\r\n\r\n",
        )
        .await
        .unwrap();
        let mut hdr = Vec::new();
        let mut byte = [0u8; 1];
        while !hdr.ends_with(b"\r\n\r\n") {
            tls.read_exact(&mut byte).await.unwrap();
            hdr.push(byte[0]);
        }
        assert!(
            std::str::from_utf8(&hdr)
                .unwrap()
                .starts_with("HTTP/1.1 101")
        );

        let mut connect_raw = BytesMut::new();
        encode_packet(
            ProtocolVersion::V5,
            &connect_v5("wss-cli", true, 0),
            &mut connect_raw,
        );
        let mut ws_frame = BytesMut::new();
        ws_frame.put_u8(0x82);
        ws_frame.put_u8(0x80 | (connect_raw.len() as u8));
        let mask = [0x55, 0x66, 0x77, 0x88];
        ws_frame.extend_from_slice(&mask);
        for (i, &b) in connect_raw.iter().enumerate() {
            ws_frame.put_u8(b ^ mask[i & 3]);
        }
        tls.write_all(&ws_frame).await.unwrap();

        let mut fhdr = [0u8; 2];
        tls.read_exact(&mut fhdr).await.unwrap();
        assert_eq!(fhdr[0], 0x82);
        let flen = (fhdr[1] & 0x7F) as usize;
        let mut fpayload = vec![0u8; flen];
        tls.read_exact(&mut fpayload).await.unwrap();
        let mut fr_check = MqttFrameReader::new(65536);
        let mut cursor = std::io::Cursor::new(fpayload);
        let _ = fr_check.read_more(&mut cursor).await.unwrap();
        assert!(matches!(
            fr_check.try_decode(Some(ProtocolVersion::V5)).unwrap(),
            Some(Packet::ConnAck(ca)) if ca.reason_code == reason::SUCCESS
        ));
    }

    mqtt.stop().await;
    ctx.stop().await;
    cluster.stop().await;
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
