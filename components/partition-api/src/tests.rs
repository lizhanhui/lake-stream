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
