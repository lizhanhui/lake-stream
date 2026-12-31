use std::time::{Duration, UNIX_EPOCH};

use broker_kv::control::{PartitionSpec, Server};
use broker_kv::{Assignment, PartitionId, RangePartition, TableId};

use uuid::Uuid;

use super::*;
#[test]
fn coverage_requires_contiguous_published_ranges_with_current_identity() {
    let mut map = PartitionMap::default();
    assert!(probe_keys(&map, 20).is_err());
    let server = Server {
        id: 11,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:9411".into(),
    };
    map.servers.insert(server.id, server.clone());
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
        map.tables.entry(20).or_default().push(spec);
        let route = Assignment {
            range,
            generation,
            epoch: 1,
            server_id: server.id,
            incarnation: server.incarnation,
        };
        map.routes.insert(id, route);
    }
    assert_eq!(
        probe_keys(&map, 20).unwrap(),
        [PartitionKey::new(0, ""), split]
    );
    let mut gap = map.clone();
    gap.tables.get_mut(&20).unwrap()[1].range.lower = Some(PartitionKey::new(0x5352, ""));
    gap.routes.get_mut(&2).unwrap().range.lower = Some(PartitionKey::new(0x5352, ""));
    assert!(probe_keys(&gap, 20).is_err());
    let mut stale = map.clone();
    stale.routes.get_mut(&1).unwrap().generation = Uuid::new_v4();
    assert!(probe_keys(&stale, 20).is_err());
    map.routes.remove(&2);
    assert!(probe_keys(&map, 20).is_err());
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
