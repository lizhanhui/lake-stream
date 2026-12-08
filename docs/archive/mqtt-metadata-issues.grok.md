# Review: MQTT metadata on MySQL / OceanBase

Commit reviewed:

- `81436c434d7c5180cd0bf048522068918a2def39` — refactor(broker,mqtt): remove TiKV and kv-store, unify MQTT metadata on MySQL/OceanBase

Scope: `components/broker-core/migrations/V1__broker_initial_schema.sql`, `BrokerMetadataStore` route checkpoints, `protocol-mqtt` `MqttStateStore` (sessions, subscriptions, cursors, filter floors, inflight, QoS 2, wills, retained), and the session / will / route call sites. Design note: `docs/plan/mqtt-metadata.md`.

The lease transaction, `ON DELETE CASCADE` expiry, monotonic cursors, and the retained `(is_dollar, topic)` prefix scan match that design. A failed disconnect or orphan sweep can leave a live session row with an unscheduled will, a QoS 2 upsert can append twice, and a route flush can delete a filter that RAM still holds.

Reviewed by reading `81436c43`. The suites cited in the commit message were not re-run.

## What holds up

- `acquire_session_lease` locks `broker_mqtt_session` with `SELECT … FOR UPDATE`, bumps `session_epoch`, purges child rows when the session is not present, and upserts or deletes the will in the same transaction. Duplicate-key `1062` is retried.
- `delete_will_if_epoch` and `delete_disconnected_session_if_epoch` are fenced. Expiry GC publishes a pending will before the cascading session delete.
- `broker_mqtt_cursor` and `broker_mqtt_share_cursor` advance with `GREATEST`, so an older ack cannot rewind a newer one.
- Retained topics are `VARBINARY` under primary key `(is_dollar, topic)`. `#` scans are paginated on that key and do not cross the `$` namespace.
- `u32::MAX` session expiry is stored as `expires_at_ms NULL` and is excluded from the expiry scan, matching MQTT 5.0 session-expiry `UINT_MAX`.

## Accepted assumptions

- `V1__broker_initial_schema.sql` is edited in place. The broker schema is still in development; a new migration version is not required to keep the file maintainable. Refinery checksums matter only after a database has applied an older V1.

## Summary

| ID | Severity | Area | Title |
|----|----------|------|-------|
| MQTT-011 | High | Session / Will | A failed disconnect or orphan recovery leaves `connected = 1` and never schedules the will |
| MQTT-012 | High | QoS 2 | The dedup insert upserts, so a racing writer zeroes the marker and appends again |
| MQTT-013 | High | Session epoch | Subscription, cursor, inflight, and QoS 2 writes are not fenced by `session_epoch` |
| MQTT-014 | Medium | Sub routes | A flush that both adds and removes one filter deletes the row RAM still holds |
| MQTT-015 | Low | Schema limits | Client ids and topics longer than the `VARBINARY` columns fail as SQL errors |

---

## MQTT-011 — A failed disconnect or orphan recovery leaves `connected = 1` and never schedules the will

**Severity:** High (the will never fires, and the session row stays live until the broker incarnation is swept — and that sweep can no-op too)

**Locations:**

- `components/protocol-mqtt/src/store.rs` — `disconnect_session`, `recover_orphaned_session`
- `components/protocol-mqtt/src/session/lifecycle.rs` — `cleanup_disconnect`
- `components/protocol-mqtt/src/will.rs` — `sweep_dead_broker`

### Root cause

Both retry loops collapse exhaustion into a successful empty outcome.

`disconnect_session` returns `Ok(DisconnectOutcome::EpochMismatch)` after `MAX_TXN_RETRIES` lock errors (`1213` / `1205`). That is the same value returned when another connection already owns the row. `recover_orphaned_session` returns `Ok(None)`, the same value returned when the row is already disconnected or owned by a different broker.

`cleanup_disconnect` treats mismatch and any `Err` as "stop":

```rust
Ok(DisconnectOutcome::Updated { fire_will_immediately }) => fire_will_immediately,
Ok(DisconnectOutcome::EpochMismatch) | Err(_) => return,
```

`sweep_dead_broker` ignores `Ok(None)` and only logs `Err`. The sweep runs once, from the dead-broker event. It does not retain the client id for another pass.

### Failure mode

The TCP connection is already gone. The session row is still `connected = 1`, `expires_at_ms` is `NULL`, and `broker_mqtt_will.fire_at_ms` is `NULL`.

- `list_due_wills` requires `fire_at_ms IS NOT NULL`.
- `list_expired_sessions` requires `connected = 0`.
- Orphan recovery is the only remaining path, and a false `Ok(None)` removes this client from that path.

A deadlock against `acquire_session_lease` (both lock `broker_mqtt_session`, then the will row) is enough to exhaust the eight attempts. The will is never published.

### Fix

Return the last error from both retry loops. Keep `EpochMismatch` and `Ok(None)` for the real checks inside the transaction (`session_epoch` mismatch, or `connected = 0` / different `broker_id`).

`cleanup_disconnect` should retry a transient failure. It should return only when the transaction commits or the locked row's epoch is actually different.

`sweep_dead_broker` should retry clients that returned `Err` until recovery commits or the locked row shows the session is no longer owned by the dead incarnation.

---

## MQTT-012 — The dedup insert upserts, so a racing writer zeroes the marker and appends again

**Severity:** High (one QoS 2 publish becomes two LakeStream appends)

**Locations:**

- `components/protocol-mqtt/src/store.rs` — `insert_qos2_in_pending`
- `components/protocol-mqtt/src/session/handlers.rs` — QoS 2 `PUBLISH` arm

### Root cause

The handler treats "no row" plus a successful insert as ownership of the packet id, then appends:

```rust
Ok(Some(_)) => (reason::SUCCESS, None),
Ok(None) => {
    insert_qos2_in_pending(...)?;
    publish_mqtt(...).await?;
    update_qos2_in(...).await;
}
```

`get_qos2_in` and `insert_qos2_in_pending` are separate autocommit statements. The insert is an upsert:

```sql
INSERT INTO broker_mqtt_qos2_in
    (client_id, packet_id, stream_id, stream_offset, session_epoch)
VALUES (?, ?, 0, 0, ?)
ON DUPLICATE KEY UPDATE
    stream_id = VALUES(stream_id),
    stream_offset = VALUES(stream_offset),
    session_epoch = VALUES(session_epoch)
```

A duplicate key still returns success, and it resets `stream_id` / `stream_offset` to 0.

On one connection the read loop is sequential, so this does not fire by itself. It fires across two connections. Takeover commits the new epoch and the new connection can insert packet id 1 while the old connection is still inside `handle_inbound_packet`, before `kick_rx` is observed. The old `get` returned `None`, the upsert then clobbers the new marker, and the old connection appends a second record.

`update_qos2_in` after a successful append ignores `rows_affected`, so a marker deleted by the other connection is not put back. The append has already happened.

### Fix

Reserve with a plain `INSERT`. On `1062`, do not append; return PUBREC success the same way `Ok(Some(_))` does. Do not update `stream_id` or `stream_offset` of an existing row back to 0.

Check `rows_affected` on `update_qos2_in`. A zero-row update after a successful append means the marker was removed and the dedup record must be reconciled before PUBREC.

---

## MQTT-013 — Subscription, cursor, inflight, and QoS 2 writes are not fenced by `session_epoch`

**Severity:** High (a kicked connection commits into the new session and `GREATEST` skips records)

**Locations:**

- `components/protocol-mqtt/src/store.rs` — `persist_subscribe_batch`, `delete_subscriptions`, `upsert_cursors_monotonic`, `upsert_inflight_out`, `delete_inflight_out`, `delete_qos2_in`, `upsert_share_cursor`
- `components/protocol-mqtt/src/session/lifecycle.rs` — `flush_pending_cursors`
- `components/protocol-mqtt/src/session.rs` — `taken_over` skips `cleanup_disconnect` only after the in-flight packet handler returns

### Root cause

Epoch checks exist on disconnect, will delete, and expired-session delete. The child-table writes above key only on `client_id` (and packet id or stream id). `flush_pending_cursors` reads the lease, then upserts with no lock:

```rust
if let Ok(Some(lease)) = rt.store.load_session(&state.client_id).await
    && lease.session_epoch != state.session_epoch
{
    return;
}
// ... later, no epoch predicate:
upsert_cursors_monotonic(&state.client_id, &batch, now_ms).await;
```

Same-broker takeover wakes the old connection through `ActiveSessions::register`. That kick is observed at the next `select!`. A handler already awaiting `persist_subscribe_batch`, `upsert_cursors_monotonic`, or `delete_qos2_in` still commits. Cursor upserts use `GREATEST(ack_offset, VALUES(ack_offset))`, so the zombie's higher offset becomes the new session's floor and catch-up starts past records the new connection never acked.

`persist_subscribe_batch` also overwrites `broker_mqtt_filter_floor.ack_offset` with `VALUES(ack_offset)` rather than `GREATEST`. A late floor write can move that lower bound either direction.

### Fix

Fence the writes. Either `UPDATE` / `DELETE` … `AND session_epoch = ?` against `broker_mqtt_session` in the same transaction (`SELECT session_epoch … FOR UPDATE`, abort when it differs), or store `session_epoch` on the child rows and include it in the predicate.

Hold that lock across the cursor read-and-upsert in `flush_pending_cursors`. On epoch mismatch, drop `pending_cursors` instead of writing them.

---

## MQTT-014 — A flush that both adds and removes one filter deletes the row RAM still holds

**Severity:** Medium (live mesh deltas stay correct; a peer or this broker restart hydrates the deleted row and drops the filter until the next digest snapshot)

**Locations:**

- `components/protocol-mqtt/src/sub_trie.rs` — `subscribe`, `unsubscribe`, `flush_route_deltas`
- `components/broker-core/src/metadata.rs` — `apply_broker_route_deltas`
- `components/broker-core/src/lib.rs` — `hydrate_sub_routes`

### Root cause

`pending_route_adds` and `pending_route_removes` are append-only. A filter that goes 0→1→0→1 inside the 5 ms flush is on both lists. `apply_broker_route_deltas` inserts every add, then deletes every remove:

```sql
INSERT IGNORE INTO broker_sub_route (...) VALUES (...);
DELETE FROM broker_sub_route
 WHERE broker_id = ? AND incarnation_id = ? AND topic_filter = ?;
```

The in-memory refcount is 1, and the mesh delta already updated peers. MySQL no longer has the row. The error path requeues from the current refcount. The success path does not, so the bad checkpoint is durable.

`hydrate_sub_routes` then skips an empty read:

```rust
Ok(filters) => {
    if !filters.is_empty() {
        sub_router.replace_broker_routes(peer.broker_id, peer.incarnation_id, &filters);
    }
}
```

A lagged mesh refresh never clears a broker that dropped its last route. A restart hydrates the missing filter and does not route to it until `SubRouteDigest` fails the CRC and a snapshot arrives (about 5 s).

### Fix

Under the trie write lock, before the SQL call, keep an add only when `refcounts` contains the filter and a remove only when it does not. If both lists contained it, one of those two outcomes is the current refcount.

Call `replace_broker_routes` for an empty filter list so a broker with no routes clears stale RAM.

---

## MQTT-015 — Client ids and topics longer than the `VARBINARY` columns fail as SQL errors

**Severity:** Low (strict SQL mode rejects the statement; the client sees a generic CONNACK / SUBACK / publish failure)

**Locations:**

- `components/broker-core/migrations/V1__broker_initial_schema.sql` — `broker_mqtt_session.client_id VARBINARY(255)`, topic and topic-filter columns `VARBINARY(512)`
- `components/protocol-mqtt/src/session.rs` — CONNECT accepts any non-empty client id the codec decoded
- `components/protocol-mqtt/src/store.rs` — binds those strings straight into the columns

### Root cause

MQTT client ids and topic names may be up to 65,535 bytes. Nothing in the codec or session path rejects a value that does not fit the column. MySQL 8.4 strict mode raises a data-too-long error. The session maps that to `UNSPECIFIED_ERROR` (v5) or `0x03` (v3.1.1), not `0x85` Client Identifier not valid and not a topic-filter error.

### Fix

Reject an overlong client id at CONNECT with `0x85` / MQTT 3.1.1 `0x02`. Reject an overlong topic or filter with the matching PUBLISH / SUBSCRIBE reason before opening the lease or subscription transaction.
