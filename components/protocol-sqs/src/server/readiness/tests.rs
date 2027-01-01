use std::time::{Duration, UNIX_EPOCH};

use partition_client::control::{PartitionMap, PartitionSpec, Pending, Server};
use partition_client::{Assignment, PartitionId, RangePartition, TableId};

use uuid::Uuid;

use super::*;

#[test]
fn coverage_requires_contiguous_published_ranges_with_current_identity() {
    let mut directory = Directory {
        heartbeat_timeout_ms: 3000,
        term: 1,
        map: PartitionMap::default(),
        pending: Default::default(),
        sessions: Default::default(),
        transfers: Default::default(),
        writer_tokens: Default::default(),
        recovery_floors: Default::default(),
    };
    assert_eq!(probe_keys(&directory, 20), Err("missing SQS table"));
    let server = Server {
        id: 11,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:9411".into(),
    };
    directory.map.servers.insert(server.id, server.clone());
    let split = PartitionKey::new(0x5351, "");
    for (id, lower, upper) in [
        (1, None, Some(split.clone())),
        (2, Some(split.clone()), None),
    ] {
        let range = RangePartition {
            id: PartitionId(id),
            table: TableId(20),
            lower,
            upper,
        };
        let generation = Uuid::new_v4();
        let spec = PartitionSpec {
            range: range.clone(),
            generation,
            binding: format!("test-{id}"),
            managed_failover: true,
        };
        directory.map.tables.entry(20).or_default().push(spec);
        let route = Assignment {
            range,
            generation,
            epoch: 1,
            server_id: server.id,
            incarnation: server.incarnation,
        };
        directory.map.routes.insert(id, route);
    }
    assert_eq!(
        probe_keys(&directory, 20).unwrap(),
        [PartitionKey::new(0, ""), split]
    );
    let mut gap = directory.clone();
    gap.map.tables.get_mut(&20).unwrap()[1].range.lower = Some(PartitionKey::new(0x5352, ""));
    gap.map.routes.get_mut(&2).unwrap().range.lower = Some(PartitionKey::new(0x5352, ""));
    assert_eq!(probe_keys(&gap, 20), Err("invalid SQS table layout"));
    let mut stale = directory.clone();
    stale.map.routes.get_mut(&1).unwrap().generation = Uuid::new_v4();
    assert_eq!(probe_keys(&stale, 20), Err("stale SQS range assignment"));
    let removed = directory.map.routes.remove(&2).unwrap();
    assert_eq!(probe_keys(&directory, 20), Err("unpublished SQS range"));
    directory.pending.insert(
        2,
        Pending {
            operation: Uuid::new_v4(),
            assignment: removed,
            session: None,
            writer_token: 1,
            fencing: false,
        },
    );
    assert_eq!(
        probe_keys(&directory, 20),
        Err("pending SQS range assignment")
    );
}

#[test]
fn clock_guard_rejects_forward_and_backward_jumps() {
    let base = UNIX_EPOCH + Duration::from_secs(1000);
    let elapsed = Duration::from_secs(1);
    let now = base + elapsed;
    assert!(clock_ok(base, elapsed, now + Duration::from_millis(250)));
    assert!(!clock_ok(base, elapsed, now + Duration::from_millis(251)));
    assert!(!clock_ok(base, elapsed, now - Duration::from_millis(251)));
}
