use super::*;

#[test]
fn fallback_seal_quorum_intersects_every_write_quorum() {
    assert_eq!(fallback_seal_quorum(1), 1);
    assert_eq!(fallback_seal_quorum(2), 1);
    assert_eq!(fallback_seal_quorum(3), 2);
    assert_eq!(fallback_seal_quorum(4), 2);
    assert_eq!(fallback_seal_quorum(5), 3);
}

#[test]
fn rf3_fallback_seal_rejects_single_secondary_to_prevent_split_brain() {
    // Under RF=3, sealing only 1 secondary leaves {Primary, Secondary2}
    // able to form a 2-node write quorum — must fail closed.
    let res = resolve_secondary_seal_quorum(3, &[(ExtentId(1), 0, 100, 1000, 1100)]);
    assert!(res.is_err());

    // Sealing both secondaries intersects every RF=3 write quorum and picks
    // the highest (extent_id, end_offset), preserving all ACKed writes and
    // autonomous extent rollovers.
    let picked = resolve_secondary_seal_quorum(
        3,
        &[
            (ExtentId(1), 0, 900, 1000, 1900),
            (ExtentId(2), 1000, 1050, 2000, 2050),
        ],
    )
    .expect("2 sealed secondaries satisfy RF=3 seal quorum");
    assert_eq!(picked, (ExtentId(2), 1000, 1050, 2000, 2050));
}
