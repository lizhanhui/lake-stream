# Full OASIS MQTT v3.1.1 & v5.0 Spec Parity (`unified-broker-mqtt-2`)

> **Storage update:** All MQTT protocol metadata (`broker_mqtt_will`, `broker_mqtt_inflight`,
> sessions, subscriptions, cursors, retained messages, `$share` cursors, and discovery indexes)
> was subsequently migrated out of MySQL into `broker-kv` (`NS 1..=6`; zero `broker_mqtt_*` SQL
> tables remain and `sqlx` was removed from `protocol-mqtt`). Only `broker_shared_sub_route`
> remains in `broker-core`'s MySQL schema (`V1__broker_initial_schema.sql`). See
> [`mqtt-metadata.md`](mqtt-metadata.md) for the current KV codecs preserving
> the exact v5 properties (`message_expiry_secs`, `PublishProperties`, `sub_ids`) added here.

## Goal

Close every normative compliance violation, partial-support gap, and missing feature identified by auditing `components/protocol-mqtt` and `components/broker-core` against the official [OASIS MQTT v5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/mqtt-v5.0.html) and [OASIS MQTT v3.1.1](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html) specifications.

## Architecture Overview

```mermaid
flowchart LR
    subgraph transports [Transport Listeners]
        TCP["TCP :1883"]
        TLS["TLS / mTLS :8883\n(tokio-rustls)"]
        WS["WS :80 (disabled by default)\nWSS :443 (auto-enabled with TLS certs)\n(Sec-WebSocket-Protocol: mqtt)"]
    end

    subgraph mqtt [protocol-mqtt]
        Codec["Strict v3.1.1 / v5.0 Codec\n(varint, duplicate props, AUTH, MaxPacketSize)"]
        Session["Generic serve_mqtt_stream\n(Flow Control, Aliases, AUTH, Policy, Redirection)"]
        Sys["SysTopicPublisher\n($SYS/broker/*)"]
        Store["MqttStateStore\n(broker-kv NS 1..=6: sessions, inflight metadata, Wills, indexes)"]
    end

    subgraph core [broker-core]
        Sec["SecurityServices\n(+ EnhancedAuthenticator)"]
        Meta["BrokerMetadataStore\n(+ broker_shared_sub_route)"]
    end

    TCP --> Session
    TLS --> Session
    WS --> Session
    Session --> Codec
    Session --> Sec
    Session --> Store
    Session --> Meta
    Sys --> core
```

## Phase 1: Strict Wire Codec & Property Validation (`codec/{mod,decode,encode}.rs`)

- **Minimal Variable Byte Integer & trailing-byte validation** (`components/protocol-mqtt/src/codec/decode.rs`):
  - Reject non-minimal overlong Variable Byte Integers (e.g., `0x80 0x00` for `0`, MQTT 5.0 §1.5.5 Table 1-1).
  - Reject trailing unread bytes at the end of `CONNECT`, `PUBACK`/`PUBREC`/`PUBREL`/`PUBCOMP`, and `DISCONNECT` (`0x81 Malformed Packet`).
  - Optional disallowed Unicode control/non-character rejection (§1.5.4 / §5.4.9) controlled by `BrokerConfig`.
- **Full property & duplicate-property validation** (MQTT 5.0 §2.2.2.2):
  - Reject duplicate occurrences of every single-value property across `CONNECT`, `Will`, `PUBLISH`, `SUBSCRIBE`, `DISCONNECT`, and `AUTH` (`0x82 Protocol Error`).
  - Validate `PAYLOAD_FORMAT_INDICATOR <= 1`, reject wildcards (`+`/`#`) in `RESPONSE_TOPIC` on both `PUBLISH` and `Will` (`[MQTT-3.3.2-14]`), validate `UNSUBSCRIBE` v5 properties instead of skipping them, reject `Authentication Data` without `Authentication Method` (§3.1.2.11.10), and validate `DISCONNECT` reason codes (`[MQTT-3.14.2-1]`).
  - Reject client-to-server `PUBLISH` containing `SUBSCRIPTION_IDENTIFIER` (`[MQTT-3.3.4-6]`).
- **Complete packet structs & encoder** (`components/protocol-mqtt/src/codec/{mod,encode}.rs`):
  - Expand `Packet::Auth(AuthPacket)` (`reason_code`, `auth_method`, `auth_data`, `reason_string`, `user_properties`) with fixed-header flag validation (`[MQTT-3.15.1-1]`).
  - Add missing fields to `ConnectPacket` (`request_response_information`, `auth_method`, `auth_data`), `ConnAckPacket` (`server_keep_alive`, `maximum_qos`, `response_information`, `server_reference`, `auth_method`, `auth_data`, `user_properties`), and `DisconnectPacket` (`server_reference`, `user_properties`).
  - Update `encode_packet_with_policy` to strip `Reason String` and `User Properties` if needed and return `Err(PacketExceedsClientMax)` if the packet still exceeds `client_max_packet_size` (`[MQTT-3.1.2-24]`, `[MQTT-3.1.2-25]`).

## Phase 2: Normative Protocol Fixes & In-Place Schema Updates

### Schema Changes (`components/broker-core/migrations/V1__broker_initial_schema.sql`)

Edit `V1__broker_initial_schema.sql` directly in place (development phase, no backward-compatibility constraints):

- **`broker_mqtt_will`**: add `message_expiry_secs INT UNSIGNED NULL` (computing Will `expiry_at_ms` at **Will publish time** in `components/protocol-mqtt/src/will/coordinator.rs` instead of `CONNECT` time, MQTT 5.0 §3.1.3.2.4) and rename `meta_blob` -> `metadata_blob` in place across `broker_mqtt_will` and `broker_mqtt_retained`.
- **`broker_mqtt_inflight`**: add `metadata_blob MEDIUMBLOB NOT NULL` and `sub_ids_blob BLOB NOT NULL` so reconnect retransmissions in `components/protocol-mqtt/src/session/lifecycle.rs` preserve all MQTT 5.0 `PublishProperties` (with decremented `Message Expiry Interval`) and `Subscription Identifiers` (`[MQTT-3.3.2-4..20]`, `[MQTT-3.3.4-3]`).
- **`broker_shared_sub_route`**:
  ```sql
  CREATE TABLE broker_shared_sub_route (
      broker_id      INT NOT NULL,
      incarnation_id BIGINT UNSIGNED NOT NULL,
      share_group    VARBINARY(255) NOT NULL,
      topic_filter   VARBINARY(512) NOT NULL,
      local_members  INT UNSIGNED NOT NULL,
      PRIMARY KEY (broker_id, incarnation_id, share_group, topic_filter)
  );
  ```
  Hydrated on broker startup and lagged `BrokerMesh` refreshes alongside `broker_sub_route` (`components/broker-core/src/metadata.rs` & `lib.rs`, plus added to `tests/support/mod.rs` cleanup list).

### Session, Flow Control & Error-Handling Fixes (`session.rs`, `session/{handlers,lifecycle}.rs`, `tailer.rs`, `store.rs`)

- Send `CONNACK(0x01)` on unsupported v3.1.1 protocol level / `0x84` on v5 (`[MQTT-3.1.2-2]`), and `DISCONNECT(0x81 / 0x82 / 0x93 / 0x94 / 0x95 / 0x9A / 0x9B)` before closing on Malformed, Protocol, Flow Control, Topic Alias, Packet Too Large, and Capability violations (`[MQTT-4.13.1-1]`, second `CONNECT` `[MQTT-3.1.0-2]`).
- Enforce outbound `Maximum Packet Size` on `PUBLISH` (`[MQTT-3.1.2-25]` discard oversized packet, advance cursor, never persist inflight or stall) and server-side inbound `Receive Maximum` across concurrent unacked QoS 1/2 (`[MQTT-3.3.4-7]` -> `DISCONNECT 0x93`).
- Fix `PUBREC` with `reason_code >= 0x80` (§3.5.4, §4.9, `[MQTT-4.8.2-6]`): do not send `PUBREL`, remove from `inflight_out`, replenish send quota, and do not re-deliver to another shared subscriber.
- Enforce `alias == 0 || alias > topic_alias_maximum` -> `DISCONNECT(0x94)` (`[MQTT-3.3.2-8..12]`), reject `no_local = true` on `$share` (`[MQTT-3.8.3-4]` -> `DISCONNECT 0x82`), reject `DISCONNECT` setting non-zero `Session Expiry Interval` after `CONNECT` set `0` (§3.14.2.2.2 -> `DISCONNECT 0x82`, preserving Will), and enforce `dsub.no_local` during offline `replay_stream_for_session` (`[MQTT-3.8.3-3]`).
- Wire `frame_reader.partial_deadline(frame_read_timeout_ms)` into `session.rs` `tokio::select!` for Slowloris protection.
- Return `0x91 (Packet Identifier in use)` on active QoS 2 `dup == 0` collision, propagate QoS 2 retained write errors consistently, and return `0x10 (No matching subscribers)` in v5 `PUBACK`/`PUBREC` when zero subscribers and zero Kafka bindings match.

## Phase 3: Advanced MQTT 5.0 Features & Policy Controls

- **Enhanced Authentication & Re-authentication (`AUTH` `0xF0`, §4.12 / §4.12.1)**:
  - Add `EnhancedAuthenticator` trait + `AuthExchangeStep` (`Continue`, `Success`, `Fail`) in `components/broker-core/src/security/mod.rs` and a built-in `ScramSha256Authenticator` in `components/broker-core/src/security/providers.rs`.
  - If `CONNECT` includes `Authentication Method` and none is configured/matched, reject with `CONNACK(0x8C Bad authentication method)` (`[MQTT-4.12.0-1]`); otherwise drive the `AUTH(0x18 Continue)` loop before `CONNACK(0x00)` and support post-connect `AUTH(0x19 Re-authentication)` (`[MQTT-4.12.1-1..2]`).
- **Outbound Server-to-Client Topic Aliases** (§3.1.2.11.5, §3.3.2.3.4):
  - Maintain a per-connection bounded LRU `outbound_topic_aliases` map capped at `min(client_topic_alias_maximum, configured_cap)`, emitting `(topic, alias)` on first send and `("", alias)` on subsequent sends (never exceeding client's maximum, never carrying across connections).
- **Server Policy Controls, Request/Response, Redirection & `$SYS` Telemetry**:
  - Add config fields in `components/broker-core/src/config.rs` and `conf/lake-broker.toml`:
    - `mqtt_server_keep_alive_secs: Option<u16>`
    - `mqtt_max_session_expiry_secs: Option<u32>`
    - `mqtt_max_qos: u8` (default `2`)
    - `mqtt_retain_available: bool` (default `true`)
    - `mqtt_wildcard_sub_available: bool` (default `true`)
    - `mqtt_sub_id_available: bool` (default `true`)
    - `mqtt_shared_sub_available: bool` (default `true`)
    - `mqtt_response_information: Option<String>`
    - `mqtt_validate_utf8_payload: bool` (default `false`; rejects invalid UTF-8 when `payload_format_indicator == 1` with `0x99`)
    - `mqtt_reject_disallowed_unicode: bool` (default `false`)
    - `mqtt_server_reference: Option<String>` (used with `0x9C Use another server` / `0x9D Server moved` on `CONNACK`/`DISCONNECT` redirection)
    - `mqtt_sys_topic_interval_secs: u64` (default `0` disabled; when `> 0`, publishes `$SYS/broker/{uptime,clients/connected,messages/received,messages/sent,retained/count}` via `components/protocol-mqtt/src/sys_topics.rs`).
  - Advertise negotiated/clamped values in `CONNACK` and enforce capability limits (`0x9A`, `0x9B`, `0x9E`, `0xA1`, `0xA2`).

## Phase 4: TLS / mTLS (`:8883`) & WebSocket (`ws://` / `wss://`) Transports

- Refactor `serve_mqtt_connection` in `components/protocol-mqtt/src/session.rs` to generic `serve_mqtt_stream<S: AsyncRead + AsyncWrite + Unpin + Send>` with an optional `tls_peer_cn: Option<String>` identity hint.
- Add `components/protocol-mqtt/src/transport.rs`:
  - **TLS / mTLS acceptor** using `tokio-rustls` + `rustls-pemfile` (injecting cert/key/CA paths strictly from config/secret mounts, redacted in `Debug`).
  - **WebSocket (`ws://` and `wss://`) adapter** using `tokio-tungstenite` enforcing OASIS §6 (`[MQTT-6.0.0-1..4]`):
    - Negotiate `Sec-WebSocket-Protocol: mqtt` exclusively.
    - Close the network connection on any non-binary data frame (`[MQTT-6.0.0-1]`).
    - Accept any URI path (`/`, `/mqtt`, etc.).
    - Stream binary payloads through `MqttFrameReader` without assuming 1:1 WebSocket-frame-to-MQTT-packet alignment (`[MQTT-6.0.0-2]`).
- Transport defaults and configuration in `components/broker-core/src/config.rs`, `conf/lake-broker.toml`, `components/protocol-mqtt/src/server.rs`, and `src/bin/lake-broker.rs`:
  - **TLS / mTLS (`mqtts://`)**: `mqtt_tls_port = 8883` (configurable), auto-enabled when `mqtt_tls_cert_path` + `mqtt_tls_key_path` are configured (`mqtt_tls_enabled: Option<bool>` for explicit override).
  - **WebSocket (`ws://`)**: `mqtt_ws_port = 80` (configurable), `mqtt_ws_enabled = false` by default.
  - **WebSocket over TLS (`wss://`)**: `mqtt_wss_port = 443` (configurable), auto-enabled when `mqtt_tls_cert_path` + `mqtt_tls_key_path` are configured (`mqtt_wss_enabled: Option<bool>` for explicit override).

## Phase 5: Conformance Test Suite & Verification

- Expand `components/protocol-mqtt/src/codec/tests.rs` covering malformed packets, non-minimal varints, trailing bytes, duplicate single-value properties, `AUTH`, and `Maximum Packet Size` policy edge cases.
- Add `tests/mqtt/spec_conformance.rs` verifying end-to-end:
  - v3.1.1 & v5.0 normative reason codes (`0x01`/`0x84`, `0x81`, `0x82`, `0x8C`, `0x91`, `0x93`, `0x94`, `0x95`, `0x99`, `0x9A`, `0x9B`, `0x9C`, `0x10`).
  - Will `Message Expiry Interval` measured from publish time, oversized outbound `PUBLISH` discard, `PUBREC >= 0x80` quota release, inflight v5 property round-trip, `no_local` offline replay suppression, and Slowloris partial-frame timeout.
  - `AUTH` SCRAM-SHA-256 + `0x19` re-authentication, outbound Topic Aliases, `Response Information`, Server Keep-Alive / Session Expiry clamping, `$share` cluster hydration across broker restart, `$SYS` telemetry, TLS/mTLS (`mqtts://`), and WebSocket (`ws://` / `wss://` with `Sec-WebSocket-Protocol: mqtt`, split/coalesced frames, non-binary frame close).
- Verify with:
  - `cargo fmt --all -- --check`
  - `cargo clippy --workspace --all-targets -- -D warnings`
  - `cargo test --workspace --lib`
  - `cargo test --test mqtt` (against local MySQL, `CARGO_TARGET_DIR=/data/repo/lake-stream/target`).
