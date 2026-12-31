use flatbuffers::FlatBufferBuilder;
use serde_json::json;
use uuid::Uuid;

use super::fields::{decode_enrollment, encode_profile, encode_server};
use super::{
    decode_command, decode_control_reply, decode_control_request, decode_forward, decode_map,
    encode_control_reply, encode_control_request, encode_forward,
};
use crate::control::{
    CatalogSnapshot, Change, Command, ControlView, Directory, PartitionMap, PartitionSpec,
    PmControlRequest, PmForward, PmReply, PmRequest, Receipt, Server, TableProfile,
};
use crate::fb::lake_stream::partition as fb;
use crate::{PartitionId, RangePartition, TableId};

const PROFILE: TableProfile = TableProfile {
    storage_class: 2,
    replication_factor: 3,
};

fn server(id: u64) -> Server {
    Server {
        id,
        endpoint: "ps:8000".to_owned(),
        incarnation: Uuid::new_v4(),
    }
}

fn spec(table: u32) -> PartitionSpec {
    let range = RangePartition {
        id: PartitionId(u64::from(table) + 10),
        table: TableId(table),
        lower: None,
        upper: None,
    };
    PartitionSpec {
        range,
        generation: Uuid::new_v4(),
        binding: format!("table-{table}/range"),
        managed_failover: true,
    }
}

fn managed_request(table: u32, profile: TableProfile) -> PmControlRequest {
    let change = Change::BootstrapManaged {
        table: TableId(table),
        partitions: vec![spec(table)],
        profile,
    };
    let command = Command {
        term: 3,
        request: Uuid::new_v4(),
        expected_revision: 19,
        change,
    };
    PmControlRequest {
        deadline_ms: None,
        request: PmRequest::Execute(command),
    }
}

#[test]
fn enrollment_round_trips_as_request_forward_and_command() {
    let boot = json!({
        "endpoint": "ps:8000",
        "incarnation": Uuid::new_v4(),
        "session": Uuid::new_v4(),
        "previous_id": 17, "observed_revision": 24,
    });
    let enroll = json!({"Enroll": {
        "cluster": "test", "term": 3, "expected_revision": 42, "boot": boot,
    }});
    let execute = json!({"Execute": {
        "term": 3, "request": boot["incarnation"], "expected_revision": 42,
        "change": {"Enroll": {"boot": boot, "prune": [6,7]}},
    }});
    for value in [enroll, execute] {
        let request = PmControlRequest {
            deadline_ms: Some(99),
            request: serde_json::from_value(value.clone()).unwrap(),
        };
        let wire = encode_control_request(&request);
        let decoded = decode_control_request(&wire).unwrap();
        assert_eq!(serde_json::to_value(&decoded.request).unwrap(), value);
        let forward = PmForward {
            cluster: "test".to_owned(),
            target: 5,
            hop: 1,
            deadline_ms: 99,
            request: decoded.request,
        };
        let forwarded = decode_forward(&encode_forward(&forward)).unwrap();
        assert_eq!(forwarded.request, request.request);
    }
}

#[test]
fn managed_bootstrap_round_trips_with_wal_requirements() {
    let request = managed_request(7, PROFILE);
    let wire = encode_control_request(&request);
    let decoded = decode_control_request(&wire).unwrap();
    assert_eq!(decoded.request, request.request);
    let json = serde_json::to_value(decoded.request).unwrap();
    assert_eq!(
        serde_json::from_value::<PmRequest>(json).unwrap(),
        request.request
    );
}

#[test]
fn map_preserves_profiles_and_enrolled_sessions_across_serde_and_flatbuffers() {
    let profiles = json!({"7": {"storage_class": 1, "replication_factor": 3}});
    let input = json!({
        "revision": 12,
        "tables": {"7": [spec(7)], "8": [spec(8)]},
        "profiles": profiles,
        "servers": {
            "2": {"id": 2, "incarnation": Uuid::new_v4(), "endpoint": "manual:8000"},
            "3": {"id": 3, "incarnation": Uuid::new_v4(), "endpoint": "ps:8000"},
        },
        "enrolled": {"3": Uuid::new_v4()},
        "routes": {},
    });
    let map: PartitionMap = serde_json::from_value(input.clone()).unwrap();
    let wire = encode_control_reply(&PmReply::Map(map.clone()));
    let PmReply::Map(decoded) = decode_control_reply(&wire).unwrap() else {
        panic!("expected a map reply");
    };
    assert_eq!(decoded, map);
    assert_eq!(serde_json::to_value(decoded).unwrap(), input);
}

#[test]
fn directory_and_view_preserve_managed_and_admin_tables() {
    let mut map = PartitionMap::default();
    map.tables.insert(7, vec![spec(7)]);
    let wire = encode_control_reply(&PmReply::Map(map.clone()));
    assert!(
        matches!(decode_control_reply(&wire).unwrap(), PmReply::Map(decoded) if decoded == map)
    );
    map.tables.insert(8, vec![spec(8)]);
    map.profiles.insert(8, PROFILE);
    map.servers.insert(4, server(4));
    map.enrolled.insert(4, Uuid::new_v4());
    let directory = Directory {
        heartbeat_timeout_ms: 60000,
        term: 3,
        map: map.clone(),
        pending: Default::default(),
        sessions: Default::default(),
        transfers: Default::default(),
        writer_tokens: Default::default(),
        recovery_floors: Default::default(),
    };
    let wire = encode_control_reply(&PmReply::Directory(directory));
    assert!(
        matches!(decode_control_reply(&wire).unwrap(), PmReply::Directory(decoded) if decoded.map == map && decoded.heartbeat_timeout_ms == 60000)
    );
    let receipt = Receipt {
        digest: [7; 32],
        revision: 2,
        partition_id: Some(18),
    };
    let catalog = CatalogSnapshot {
        pruned_through: 15,
        receipts: [(Uuid::new_v4(), receipt)].into(),
        map,
        ..Default::default()
    };
    let view = ControlView { term: 3, catalog };
    let wire = encode_control_reply(&PmReply::View(view.clone()));
    assert!(
        matches!(decode_control_reply(&wire).unwrap(), PmReply::View(decoded) if decoded == view)
    );
}

#[test]
fn enrollment_rejects_missing_or_malformed_boot_identity() {
    assert!(decode_enrollment(None).is_err());
    let endpoint = Some("ps:8000");
    let incarnation = Some(&[1u8; 16][..]);
    let session = Some(&[2u8; 16][..]);
    let nil = Some(&[0u8; 16][..]);
    for (endpoint, incarnation, session) in [
        (None, incarnation, session),
        (endpoint, None, session),
        (endpoint, incarnation, Some(&[2u8; 15][..])),
        (Some(" "), incarnation, session),
        (endpoint, nil, session),
        (endpoint, incarnation, nil),
    ] {
        let mut fbb = FlatBufferBuilder::new();
        let args = fb::EnrollmentArgs {
            endpoint: endpoint.map(|s| fbb.create_string(s)),
            incarnation: incarnation.map(|v| fbb.create_vector(v)),
            session: session.map(|v| fbb.create_vector(v)),
            previous_id: 0,
            observed_revision: 0,
        };
        let boot = fb::Enrollment::create(&mut fbb, &args);
        fbb.finish(boot, None);
        let boot = flatbuffers::root::<fb::Enrollment>(fbb.finished_data()).unwrap();
        assert!(decode_enrollment(Some(boot)).is_err(), "{boot:?}");
    }
}

#[test]
fn map_rejects_orphan_zero_and_nil_enrollments() {
    for (server_id, id, session) in [
        (4, 9, Uuid::new_v4()),
        (0, 0, Uuid::new_v4()),
        (4, 4, Uuid::nil()),
    ] {
        let mut map = PartitionMap::default();
        map.servers.insert(server_id, server(server_id));
        map.enrolled.insert(id, session);
        let wire = encode_control_reply(&PmReply::Map(map));
        assert!(decode_control_reply(&wire).is_err(), "{id}, {session}");
    }
}

#[test]
fn map_rejects_missing_malformed_or_duplicate_enrolled_sessions() {
    let server = server(4);
    let session = Uuid::new_v4();
    let bytes = Some(session.as_bytes().as_slice());
    for values in [&[None][..], &[Some(&[1u8; 15][..])], &[bytes, bytes]] {
        let mut fbb = FlatBufferBuilder::new();
        let server_info = encode_server(&mut fbb, &server);
        let servers = fbb.create_vector(&[server_info]);
        let entries: Vec<_> = values
            .iter()
            .map(|value| {
                let args = fb::EnrolledEntryArgs {
                    server_id: server.id,
                    session: value.map(|v| fbb.create_vector(v)),
                };
                fb::EnrolledEntry::create(&mut fbb, &args)
            })
            .collect();
        let args = fb::PartitionMapArgs {
            servers: Some(servers),
            enrolled: Some(fbb.create_vector(&entries)),
            ..Default::default()
        };
        let map = fb::PartitionMap::create(&mut fbb, &args);
        fbb.finish(map, None);
        let map = flatbuffers::root::<fb::PartitionMap>(fbb.finished_data()).unwrap();
        assert!(decode_map(map).is_err(), "{values:?}");
    }
}

#[test]
fn managed_bootstrap_rejects_missing_profile() {
    let mut fbb = FlatBufferBuilder::new();
    let request = fbb.create_vector(Uuid::new_v4().as_bytes());
    let args = fb::ChangeBootstrapManagedArgs {
        table_id: 7,
        ..Default::default()
    };
    let change = fb::ChangeBootstrapManaged::create(&mut fbb, &args);
    let args = fb::PmCommandArgs {
        request: Some(request),
        change_type: fb::ChangeSpec::ChangeBootstrapManaged,
        change: Some(change.as_union_value()),
        ..Default::default()
    };
    let command = fb::PmCommand::create(&mut fbb, &args);
    fbb.finish(command, None);
    let command = flatbuffers::root::<fb::PmCommand>(fbb.finished_data()).unwrap();
    assert!(decode_command(command).is_err());
}

#[test]
fn managed_bootstrap_rejects_invalid_wal_requirements() {
    for (storage_class, replication_factor) in [(0, 1), (3, 2), (2, 0)] {
        let profile = TableProfile {
            storage_class,
            replication_factor,
        };
        let wire = encode_control_request(&managed_request(7, profile));
        assert!(decode_control_request(&wire).is_err(), "{profile:?}");
    }
}

#[test]
fn map_rejects_orphan_profiles() {
    let mut map = PartitionMap::default();
    map.profiles.insert(7, PROFILE);
    let wire = encode_control_reply(&PmReply::Map(map));
    assert!(decode_control_reply(&wire).is_err());
}

#[test]
fn managed_profile_requires_nonzero_table_id() {
    let wire = encode_control_request(&managed_request(0, PROFILE));
    assert!(decode_control_request(&wire).is_err());
    let mut map = PartitionMap::default();
    map.tables.insert(0, vec![spec(0)]);
    map.profiles.insert(0, PROFILE);
    let wire = encode_control_reply(&PmReply::Map(map));
    assert!(decode_control_reply(&wire).is_err());
}

#[test]
fn map_rejects_missing_and_duplicate_profile_values() {
    for values in [&[None][..], &[Some(PROFILE), Some(PROFILE)]] {
        let mut fbb = FlatBufferBuilder::new();
        let args = fb::TablePartitionsEntryArgs {
            table_id: 7,
            ..Default::default()
        };
        let table = fb::TablePartitionsEntry::create(&mut fbb, &args);
        let tables = fbb.create_vector(&[table]);
        let entries: Vec<_> = values
            .iter()
            .map(|value| {
                let profile = value.map(|p| encode_profile(&mut fbb, p));
                let args = fb::TableProfileEntryArgs {
                    table_id: 7,
                    profile,
                };
                fb::TableProfileEntry::create(&mut fbb, &args)
            })
            .collect();
        let profiles = fbb.create_vector(&entries);
        let args = fb::PartitionMapArgs {
            tables: Some(tables),
            profiles: Some(profiles),
            ..Default::default()
        };
        let map = fb::PartitionMap::create(&mut fbb, &args);
        fbb.finish(map, None);
        let map = flatbuffers::root::<fb::PartitionMap>(fbb.finished_data()).unwrap();
        assert!(decode_map(map).is_err(), "{values:?}");
    }
}
