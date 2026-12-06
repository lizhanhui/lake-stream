# Tower Middleware Architecture for `lake-broker` (Kafka & Shared Security/Audit)

## Design Principles & Clean-Slate Refactoring

Because the project is in active development, **code cleanliness and maintainability take priority over backward compatibility**:

- **No legacy shims or duplicate entry points:** Delete the old `dispatch_request` function entirely, replace protocol-specific `mqtt_allow_anonymous` with unified `allow_anonymous` in `BrokerConfig`, and consolidate `BrokerContext` startup options into one clean `BrokerStartOptions` struct instead of accumulating `start_with_*` variants.
- **One unified pipeline for all 20 Kafka APIs:** Route **every** Kafka API (including KIP-511 `ApiVersions`) through the same `tower::ServiceBuilder` stack so tracing, metrics, auditing, authentication, authorization, and VIP group forwarding each live in exactly one place.
- **High-ROI boundary discipline:** Use `tower` (`0.5.3`, already in `Cargo.lock`) for `protocol-kafka` request dispatch and shared `broker-core` security/audit services; keep `ExtentNode` storage RPC (`components/server`) and MQTT's stateful `SessionActor` loop direct with zero hot-path overhead.

```mermaid
flowchart LR
    subgraph kafkaConn [protocol-kafka: serve_connection]
        Frame["KafkaFrameReader + Byte Permit + FuturesOrdered"]
        Decode["Decode Raw Frame to KafkaRequest"]
        Encode["Encode KafkaResponse to Wire Bytes"]
    end

    subgraph towerStack [protocol-kafka: Tower ServiceBuilder Stack]
        L1["TraceLayer (fastrace)"]
        L2["MetricsLayer (latency + error_code)"]
        L3["AuditLayer (Admin + AuthZ denials)"]
        L4["AuthnLayer (Principal check)"]
        L5["AuthzLayer (ACL check / partial errors)"]
        L6["GroupForwardLayer (VIP 1-hop + multi-group fanout)"]
        Router["KafkaRouterService (20 API handlers)"]
    end

    subgraph sharedCore [broker-core: SecurityServices on BrokerContext]
        Authn["Authenticator (Anonymous / StaticUsers)"]
        Authz["Authorizer (AllowAll / StaticAcls)"]
        Audit["AuditSink (LogAuditSink / TestCapture)"]
    end

    subgraph mqttConn [protocol-mqtt: SessionActor Boundaries]
        MqttConn["CONNECT -> AuthN + Audit"]
        MqttPub["PUBLISH -> AuthZ(Write) + Audit"]
        MqttSub["SUBSCRIBE -> AuthZ(Read) + Audit"]
    end

    Frame --> Decode --> L1 --> L2 --> L3 --> L4 --> L5 --> L6 --> Router --> Encode
    L3 --> Audit
    L4 --> Authn
    L5 --> Authz
    MqttConn --> Authn
    MqttConn --> Audit
    MqttPub --> Authz
    MqttSub --> Authz
```

---

## 1. Workspace Dependencies

Update [`Cargo.toml`](../../Cargo.toml), [`components/broker-core/Cargo.toml`](../../components/broker-core/Cargo.toml), and [`components/protocol-kafka/Cargo.toml`](../../components/protocol-kafka/Cargo.toml):

- Add `tower = { version = "0.5", default-features = false, features = ["util"] }`, `tower-layer = "0.3"`, and `tower-service = "0.3"` to `[workspace.dependencies]` (already resolved at `0.5.3` / `0.3.x` in `Cargo.lock`).
- Keep `protocol-kafka` middleware composed via `tower::ServiceBuilder` + `tower::util::BoxCloneService` so handlers stay plain `async fn`s and avoid generic type explosion.

---

## 2. Shared Security & Audit Core (`components/broker-core/src/security/`)

Create a clean `security` subsystem (all files `< 400` lines) owned by `BrokerContext` in [`components/broker-core/src/lib.rs`](../../components/broker-core/src/lib.rs):

- **[`components/broker-core/src/security/mod.rs`](../../components/broker-core/src/security/mod.rs)**:
  - `Principal { kind: PrincipalKind, name: String }` (`Anonymous`, `User`, `Service`), `ProtocolKind` (`Kafka`, `Mqtt`), `AuthCredentials` (`Anonymous`, `UserPassword { username, password }` with redacted `Debug`).
  - `AclResource`: `Topic(String)` (normalized via `kafka_topic_to_routing_filter` so Kafka topic `home.room.23` and MQTT topic `home/room/23` share one canonical ACL namespace), `TopicFilter(String)`, `Group(String)`, `Cluster`.
  - `AclOperation`: `Read`, `Write`, `Create`, `Delete`, `Alter`, `AlterConfigs`, `Describe`, `DescribeConfigs`, `All`.
  - `AuthzDecision { Allow, Deny { reason } }`, `AuditEvent { timestamp_ms, protocol, principal, client_host, client_id, action, resource, outcome, error_code }`.
  - Traits (`Send + Sync + 'static`, `async_trait`): `Authenticator`, `Authorizer`, `AuditSink`, bundled into `SecurityServices` on `BrokerContext`.
- **[`components/broker-core/src/security/providers.rs`](../../components/broker-core/src/security/providers.rs)**:
  - `AllowAnonymousAuthenticator { allow_anonymous: bool }` (dev default: allows anonymous connections when `allow_anonymous = true`, rejects credentials when no user provider is configured).
  - `StaticUserAuthenticator` — verifies username/password pairs with constant-time comparison and redacted `Debug` (optional fallback to anonymous if enabled).
  - `AllowAllAuthorizer` and `StaticAclAuthorizer` — explicit-deny-overrides-allow rule evaluator supporting exact and MQTT `+`/`#` wildcard matching across Kafka & MQTT namespaces.
  - `LogAuditSink` — emits structured audit logs (`target: "lake_broker::audit"`) for admin mutations, authN failures, and authZ denials (avoiding per-message hot-path log storms), plus `NoopAuditSink` and `MemoryAuditSink`.
- **Clean breaking config & bootstrap cleanup:**
  - Replace `mqtt_allow_anonymous` in [`components/broker-core/src/config.rs`](../../components/broker-core/src/config.rs) (and [`conf/lake-broker.toml`](../../conf/lake-broker.toml)) with unified `allow_anonymous: bool` (default `true`) + `audit_log_enabled: bool` (default `true`).
  - Replace `BrokerContext::start_with_kv` with a single `BrokerStartOptions { kv: Option<Arc<dyn KvStore>>, security: Option<Arc<SecurityServices>> }` passed to `BrokerContext::start_with_options(config, bound_ports, opts)` (keeping `BrokerContext::start(config, bound_ports)` as the thin production default).

---

## 3. `protocol-kafka` Tower Pipeline Refactor (`components/protocol-kafka/src/`)

Replace the ~950-line monolithic [`components/protocol-kafka/src/dispatch.rs`](../../components/protocol-kafka/src/dispatch.rs) cleanly (deleting `dispatch_request` with no compatibility wrapper) with typed envelopes, focused `tower` layers, and a slim router:

- **[`components/protocol-kafka/src/envelope.rs`](../../components/protocol-kafka/src/envelope.rs)**:
  - `KafkaRequest`: `{ api_key, api_version, correlation_id, resp_hdr_ver, client_id, client_host, principal: Principal, allow_forward: bool, fetch_rotation: usize, produce_gate: Option<ProduceEnqueueGate>, raw_original: Bytes, body: KafkaRequestBody }`.
  - `KafkaRequestBody`: typed enum over all 20 Kafka APIs, including `ApiVersions { raw_version: i16 }` so even KIP-511 version-downgrade requests pass through `TraceLayer` + `MetricsLayer` cleanly.
  - `KafkaResponse`: `{ correlation_id, resp_hdr_ver, api_version, sample_error_code: i16, body: KafkaResponseBody }` supporting `Typed(...)`, `PreFramed(Bytes)` (for zero-reencode 1-hop VIP forwarding), and `None` (`Produce` `acks == 0`).
  - `KafkaResponse::from_typed(...)` extracts `sample_error_code` once per variant; `decode_kafka_request(...)` and `encode_kafka_response_envelope(...)` isolate framing completely from middleware and handlers.
- **[`components/protocol-kafka/src/middleware/`](../../components/protocol-kafka/src/middleware/)**:
  - `mod.rs`: `KafkaService = BoxCloneService<KafkaRequest, KafkaResponse, anyhow::Error>` and `build_kafka_service(ctx: Arc<BrokerContext>) -> KafkaService` via `tower::ServiceBuilder`.
  - `trace.rs` (`TraceLayer`): attaches a `fastrace` span with `kafka.api_key`, `kafka.api_version`, `kafka.client_id`, and `auth.principal`.
  - `metrics.rs` (`MetricsLayer`): single centralized site recording `kafka_requests_total` and `record_kafka_request(label, resp.sample_error_code, elapsed)` for all 20 APIs.
  - `audit.rs` (`AuditLayer`): emits `AuditEvent` via `ctx.security.audit` on admin mutations (`CreateTopics`, `DeleteTopics`, `AlterConfigs`, `IncrementalAlterConfigs`) and authorization denials (`29` / `30` / `31`).
  - `authn.rs` (`AuthnLayer` / `AuthnService`): independent authentication service populating `req.principal` via `Authenticator` (always permitting `ApiVersions` bootstrap; emitting audit event + `58` on denial).
  - `authz.rs` (`AuthzLayer` / `AuthzService`, with typed error builders in `auth_deny.rs`): independent authorization service evaluating `Authorizer` cleanly per API:
    - Single-resource APIs (`JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetFetch < v8`, `InitProducerId`, `ListGroups`, `FindCoordinator`) short-circuit directly with spec error codes (`GROUP_AUTHORIZATION_FAILED = 30` / `CLUSTER_AUTHORIZATION_FAILED = 31`).
    - Multi-resource APIs (`Produce`, `Fetch`, `ListOffsets`, `Metadata`, `CreateTopics`, `DeleteTopics`, `DescribeConfigs`, `AlterConfigs`, `IncrementalAlterConfigs`, `OffsetCommit`, `OffsetFetch >= v8`, `DescribeGroups`) filter denied topics/groups before invoking `inner`, then merge per-resource error codes (`29` / `30` / `31`) into the final response in original request order.
  - `group_forward.rs` (`GroupForwardLayer`): absorbs all 6 single-group `maybe_forward_group_request` blocks (keeping `JoinGroup`'s dynamic rebalance timeout and `SyncGroup`'s `305s` timeout) plus VIP multi-group fanout (`fanout_batched_offset_fetch`, `fanout_batched_describe_groups`), returning `KafkaResponseBody::PreFramed` on 1-hop hit.
- **[`components/protocol-kafka/src/dispatch.rs`](../../components/protocol-kafka/src/dispatch.rs)**:
  - Reduced to ~120 lines: `SUPPORTED_APIS`, `api_key_label`, `ProduceEnqueueGate`, and `KafkaRouterService` (pure `match req.body` calling `handlers::*` and returning `KafkaResponse`).
- **[`components/protocol-kafka/src/server.rs`](../../components/protocol-kafka/src/server.rs)**:
  - `KafkaServer` constructs `KafkaService` once at startup and clones it per connection/request; `serve_connection` retains `KafkaFrameReader`, `in_flight_byte_sem`, `FuturesOrdered`, and `ProduceEnqueueGate` directly.

---

## 4. Shared Security & Audit Wiring in `protocol-mqtt`

Wire `ctx.security` into [`components/protocol-mqtt/src/session.rs`](../../components/protocol-mqtt/src/session.rs) and [`components/protocol-mqtt/src/session/handlers.rs`](../../components/protocol-mqtt/src/session/handlers.rs) without changing `SessionActor`'s loop architecture:

- **`CONNECT` (`session.rs`):** Replace the hardcoded credential/anonymous check with `rt.ctx.security.authenticator.authenticate(ProtocolKind::Mqtt, creds, &peer_ip)`. Store authenticated `Principal` on `SessionState`; on denial, emit `AuditEvent` and return `0x05` (v3.1.1) / `0x87` (v5.0 `NOT_AUTHORIZED`) before acquiring any session lease.
- **`PUBLISH` (`session/handlers.rs`):** Check `rt.ctx.security.authorizer.authorize(&state.principal, AclOperation::Write, AclResource::mqtt_topic(&p.topic))` before routing; on denial, emit `AuditEvent`, drop QoS 0, and return `PUBACK`/`PUBREC` with `0x87` (`NOT_AUTHORIZED`) on QoS 1/2 (or close on v3.1.1 per spec).
- **`SUBSCRIBE` (`session/handlers.rs`):** Check `AclOperation::Read` per requested filter (`AclResource::mqtt_filter(&f.filter)`); on denial, emit `AuditEvent` and push `0x87` (v5) / `0x80` (v3.1.1) into `SUBACK` reason codes while still granting authorized filters in the same packet.

---

## 5. Verification Strategy

- **Unit tests:**
  - `broker-core::security`: `AllowAnonymousAuthenticator`, `StaticUserAuthenticator`, `StaticAclAuthorizer` (including cross-protocol `home.room.23` <-> `home/room/23` and `+`/`#` wildcard matching), and `MemoryAuditSink`.
  - `protocol-kafka::middleware`: test each `tower` layer (`MetricsLayer`, `AuditLayer`, `AuthnLayer`, `AuthzLayer` single-resource & partial multi-topic denials, `GroupForwardLayer`) in isolation using mock inner `tower::service_fn`s.
- **Integration tests:**
  - All existing suites (`cargo test --workspace --lib`, `cargo test --test kafka`, `cargo test --test mqtt`) pass cleanly.
  - Add targeted Kafka + MQTT cross-protocol AuthN/AuthZ/Audit integration tests verifying:
    - MQTT `CONNECT` authentication with `StaticUserAuthenticator` (valid credentials succeed; bad credentials rejected before lease takeover).
    - Cross-protocol ACL enforcement: a `StaticAclAuthorizer` rule denying `Write` on `home/room/23` blocks both MQTT `PUBLISH("home/room/23")` and Kafka `Produce("home.room.23")` (`TOPIC_AUTHORIZATION_FAILED = 29`) and records audit events.
    - Kafka multi-topic `Produce` / `Fetch` partial authorization returns `29` for denied topics while succeeding for allowed topics.
- **Quality gates:** `cargo clippy --workspace --all-targets -- -D warnings`, `cargo fmt --all -- --check`, and verify all modified/created `.rs` files remain `< 1,000` lines.
