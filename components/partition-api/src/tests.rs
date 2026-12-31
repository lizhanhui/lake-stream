use super::*;

const TABLE: TableId = TableId(7);

#[test]
fn ordered_keys_match_tuple_order_and_round_trip() {
    let parts: &[&[u8]] = &[
        b"",
        b"\0",
        b"\0\0",
        b"\0\xff",
        b"a",
        b"a\0",
        b"a/",
        b"aa",
        b"\xff",
        b"\xff\xff",
    ];
    let mut last = None;
    for table in [TABLE, TableId(u32::MAX)] {
        for ns in [0, 1, u16::MAX] {
            for &pk in parts {
                for &row in parts {
                    let key = Key::new(table, ns, pk, row);
                    let encoded = ordered::encode(&key).unwrap();
                    assert!(last.as_ref().is_none_or(|before| before < &encoded));
                    assert_eq!(ordered::decode(encoded.clone()).unwrap(), key);
                    last = Some(encoded);
                }
            }
        }
    }
}

#[test]
fn malformed_keys_are_rejected() {
    let good = ordered::encode(&Key::new(TABLE, 4, "\0", "")).unwrap();
    for len in 0..good.len() {
        assert!(ordered::decode(good.slice(..len)).is_err());
    }
    for (pos, byte) in [(0, 0), (1, b'I'), (9, 42)] {
        let mut bad = good.to_vec();
        bad[pos] = byte;
        assert!(ordered::decode(bad.into()).is_err());
    }
    assert!(ordered::encode(&Key::new(TABLE, 0, vec![1; MAX_COMPONENT_BYTES + 1], "")).is_err());
}

#[test]
fn exact_boundaries_and_prefix_clipping() {
    let range = RangePartition {
        id: PartitionId(9),
        table: TABLE,
        lower: Some(PartitionKey::new(1, "a")),
        upper: Some(PartitionKey::new(1, "b")),
    };
    range.validate().unwrap();
    let query = |prefix| Query {
        table: TABLE,
        scan: Scan::Prefix {
            namespace: 1,
            prefix,
        },
    };
    let bounds = ordered::bounds(&query(Bytes::new()), &range).unwrap();
    for (pk, expected) in [
        ("", false),
        ("a", true),
        ("a\0", true),
        ("b", false),
        ("c", false),
    ] {
        let k = Key::new(TABLE, 1, pk, "");
        assert_eq!(range.check(&k).is_ok(), expected);
        assert_eq!(bounds.contains(&ordered::encode(&k).unwrap()), expected);
    }
    assert!(ordered::bounds(&query("b".into()), &range).is_err());
    assert!(range.check(&Key::new(TableId(8), 1, "a", "")).is_err());
    for upper in ["", "a"] {
        assert!(
            RangePartition {
                upper: Some(PartitionKey::new(1, upper)),
                ..range.clone()
            }
            .validate()
            .is_err()
        );
    }
}

#[test]
fn binary_prefix_matches_raw_bytes() {
    let range = RangePartition {
        id: PartitionId(0),
        table: TABLE,
        lower: None,
        upper: None,
    };
    let cases: &[&[u8]] = &[
        b"",
        b"a",
        b"a\0",
        b"a\0\xff",
        b"\xff",
        b"\xff\xff",
        b"\xff\xff\0",
    ];
    for &prefix in cases {
        let query = Query {
            table: TABLE,
            scan: Scan::Prefix {
                namespace: u16::MAX,
                prefix: Bytes::from_static(prefix),
            },
        };
        let span = ordered::bounds(&query, &range).unwrap();
        for &pk in cases {
            let k = Key::new(TABLE, u16::MAX, pk, "\0");
            assert_eq!(
                span.contains(&ordered::encode(&k).unwrap()),
                pk.starts_with(prefix)
            );
        }
    }
}

#[test]
fn error_formats_virtual_stack_and_round_trips_json() {
    let err = invalid("bad key");
    let debug = format!("{err:?}");
    assert!(debug.contains("0: invalid KV operation: bad key, at "));
    assert!(debug.contains("tests.rs:"));

    let encoded = serde_json::to_vec(&err).unwrap();
    let decoded: Error = serde_json::from_slice(&encoded).unwrap();
    let remote_debug = format!("{decoded:?}");
    assert!(remote_debug.contains("0: invalid KV operation: bad key, at "));
    assert!(remote_debug.contains("errors.rs:"));
}

#[test]
fn flatbuffers_pm_control_and_forwarding_round_trip() {
    use crate::control::*;
    use crate::fb_codec::pm;

    let cmd = Command {
        term: 4,
        request: Uuid::new_v4(),
        expected_revision: 12,
        change: Change::Bootstrap {
            table: TableId(2),
            partitions: vec![PartitionSpec {
                range: RangePartition {
                    id: PartitionId(10),
                    table: TableId(2),
                    lower: None,
                    upper: Some(PartitionKey::new(3, &b"bin\0bound\xff"[..])),
                },
                generation: Uuid::new_v4(),
                binding: "s3://bucket/prefix".into(),
                managed_failover: true,
            }],
        },
    };
    let ctrl_req = PmControlRequest {
        deadline_ms: Some(987_654),
        request: PmRequest::Publish {
            cluster: "pm-dev".into(),
            command: cmd.clone(),
        },
    };
    let decoded_req = pm::decode_control_request(&pm::encode_control_request(&ctrl_req)).unwrap();
    assert_eq!(decoded_req.deadline_ms, Some(987_654));
    assert_eq!(decoded_req.request, ctrl_req.request);

    let fwd = PmForward {
        cluster: "pm-dev".into(),
        target: 2,
        hop: 1,
        deadline_ms: 987_654,
        request: PmRequest::Execute(cmd),
    };
    let decoded_fwd = pm::decode_forward(&pm::encode_forward(&fwd)).unwrap();
    assert_eq!(decoded_fwd.cluster, "pm-dev");
    assert_eq!(decoded_fwd.target, 2);
    assert_eq!(decoded_fwd.hop, 1);
    assert_eq!(decoded_fwd.request, fwd.request);

    let ans = PmAnswer::Done(Box::new(PmReply::Outcome(Err(Rejection::StaleRevision))));
    let decoded_ans = pm::decode_answer(&pm::encode_answer(&ans)).unwrap();
    assert!(matches!(
        decoded_ans,
        PmAnswer::Done(reply) if matches!(*reply, PmReply::Outcome(Err(Rejection::StaleRevision)))
    ));
}

#[test]
fn pm_failover_changes_and_heartbeat_roundtrip() {
    use crate::control::{
        Change, Command, PmControlRequest, PmReply, PmRequest, PsHeartbeat, PsRangeState,
        PsRangeStatus, Recovery, WalFenceEvidence,
    };
    use crate::fb_codec::pm;

    let op = Uuid::new_v4();
    let sess = Uuid::new_v4();
    let inc = Uuid::new_v4();
    let fence = WalFenceEvidence {
        stream_id: 42,
        previous_epoch: 3,
        sealed_epoch: 4,
        committed_end: 120,
        writer_token: 7,
    };
    let changes = [
        Change::SetManagedFailover {
            partition: PartitionId(10),
            enabled: true,
        },
        Change::BeginFailover {
            partition: PartitionId(10),
            expected_epoch: 2,
            target: 3,
            incarnation: inc,
        },
        Change::GrantFencing {
            partition: PartitionId(10),
            operation: op,
            source_epoch: 2,
        },
        Change::RetargetPending {
            partition: PartitionId(10),
            operation: op,
            expected_target: 3,
            new_target: 4,
            new_incarnation: inc,
        },
        Change::RecordWalFence {
            partition: PartitionId(10),
            operation: op,
            session: sess,
            fence: fence.clone(),
        },
        Change::Ready {
            session: sess,
            recovery: Some(Recovery {
                stream_id: 42,
                previous_epoch: 3,
                sealed_epoch: 4,
                committed_end: 120,
                revision: 99,
                writer_token: 7,
                manifest_writer_epoch: 7,
                manifest_compactor_epoch: 2,
            }),
            partition: PartitionId(10),
            operation: op,
            epoch: 3,
            server_id: 4,
            incarnation: inc,
        },
    ];
    for change in changes {
        let req = PmControlRequest {
            deadline_ms: Some(12345),
            request: PmRequest::Execute(Command {
                term: 5,
                request: Uuid::new_v4(),
                expected_revision: 8,
                change,
            }),
        };
        let dec = pm::decode_control_request(&pm::encode_control_request(&req)).unwrap();
        assert_eq!(dec.request, req.request);
    }

    let hb = PmControlRequest {
        deadline_ms: Some(54321),
        request: PmRequest::Heartbeat {
            cluster: "pm-prod".into(),
            report: PsHeartbeat {
                server_id: 2,
                incarnation: inc,
                session: sess,
                endpoint: "127.0.0.1:7902".into(),
                ready: true,
                draining: false,
                failure_domain: "az-b".into(),
                storage_class: 2,
                replication_factor: 3,
                capacity_ranges: 32,
                hosted_ranges: 4,
                supports_managed_failover: true,
                ranges: vec![
                    PsRangeStatus {
                        partition_id: 10,
                        epoch: 2,
                        operation: None,
                        state: PsRangeState::Serving,
                        error: String::new(),
                    },
                    PsRangeStatus {
                        partition_id: 11,
                        epoch: 3,
                        operation: Some(op),
                        state: PsRangeState::Failed,
                        error: "WAL truncated".into(),
                    },
                    PsRangeStatus {
                        partition_id: 12,
                        epoch: 1,
                        operation: Some(op),
                        state: PsRangeState::Blocked,
                        error: "occupied generation".into(),
                    },
                ],
            },
        },
    };
    let dec_hb = pm::decode_control_request(&pm::encode_control_request(&hb)).unwrap();
    assert_eq!(dec_hb.request, hb.request);

    let ack = PmReply::HeartbeatAck { term: 9 };
    let dec_ack = pm::decode_control_reply(&pm::encode_control_reply(&ack)).unwrap();
    assert!(matches!(dec_ack, PmReply::HeartbeatAck { term: 9 }));
}

#[test]
fn ordered_row_range_bounds_and_fb_roundtrip() {
    use crate::fb_codec::ps;
    use crate::rpc::{Operation, Request};

    let range = RangePartition {
        id: PartitionId(1),
        table: TableId(1),
        lower: Some(PartitionKey::new(4, "a")),
        upper: Some(PartitionKey::new(4, "z")),
    };
    let inside = Query {
        table: TableId(1),
        scan: Scan::RowRange {
            partition: PartitionKey::new(4, "client-1"),
            start: Bytes::from_static(b"g\x01S"),
            end: Bytes::from_static(b"g\x01T"),
        },
    };
    let span = ordered::bounds(&inside, &range).unwrap();
    assert!(span.start < span.end);

    // Invalid empty/reversed row range rejected.
    let bad = Query {
        table: TableId(1),
        scan: Scan::RowRange {
            partition: PartitionKey::new(4, "client-1"),
            start: Bytes::from_static(b"b"),
            end: Bytes::from_static(b"b"),
        },
    };
    assert!(matches!(
        ordered::bounds(&bad, &range),
        Err(Error::Invalid { .. })
    ));

    // Partition outside range returns WrongPartition.
    let outside = Query {
        table: TableId(1),
        scan: Scan::RowRange {
            partition: PartitionKey::new(4, "zz"),
            start: Bytes::from_static(b"a"),
            end: Bytes::from_static(b"b"),
        },
    };
    assert!(matches!(
        ordered::bounds(&outside, &range),
        Err(Error::WrongPartition { .. })
    ));

    // FlatBuffers round-trip of Scan::RowRange.
    let req = Request {
        exchange: Uuid::new_v4(),
        assignment: Assignment {
            range,
            generation: Uuid::new_v4(),
            server_id: 1,
            incarnation: Uuid::new_v4(),
            epoch: 1,
        },
        deadline_ms: 99_999,
        op: Operation::Scan {
            query: inside.clone(),
            limit: PageLimit::default(),
            cursor: None,
            read_time: 1234,
        },
    };
    let (buf, head) = ps::encode_request_collapsed(&req);
    let dec = ps::decode_request(&buf[head..]).unwrap();
    let Operation::Scan { query, .. } = dec.op else {
        panic!("expected Scan");
    };
    assert_eq!(query, inside);
}
