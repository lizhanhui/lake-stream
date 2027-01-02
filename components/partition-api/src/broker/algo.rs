//! Pure shared algorithms for PM broker metadata:
//! - Deterministic Kafka HRW rendezvous hashing (`broker-core/src/cluster/kafka.rs:44`)
//! - Deterministic ATG child-ID derivation (`broker-core/src/atg.rs:79`)
//! - Order-preserving binary compound key encoding (golden parity with MySQL)
//! - Canonical SHA-256 mutation fingerprinting (independent of FlatBuffer layout or map order)

use aws_lc_rs::digest;
use bytes::{BufMut, Bytes, BytesMut};

use super::atg::AtgBranchKind;
use super::{
    BindingChange, BrokerCaller, BrokerMutateRequest, BrokerMutation, DeathCandidate,
    GroupMemberDescriptor, GroupPayloadManifest, OffsetCommitItem, Peer,
};

/// Deterministic 64-bit HRW score combining `key` and `broker_id` (FNV-1a + SplitMix64 finalizer).
///
/// Matches `broker_core::cluster::rendezvous_score` bit-for-bit.
#[inline]
pub fn rendezvous_score(key: &[u8], broker_id: i32) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    for b in broker_id.to_be_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58476d1ce4e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d049bb133111eb);
    h ^ (h >> 31)
}

/// Rank tuple for HRW coordinator election: maximum `(score, broker_id)` wins.
#[inline]
pub fn rendezvous_rank(group_id: &[u8], broker_id: i32) -> (u64, i32) {
    (rendezvous_score(group_id, broker_id), broker_id)
}

/// Select the winning Kafka-eligible broker ID for `group_id`.
pub fn rendezvous_winner(
    group_id: &[u8],
    live_kafka_broker_ids: impl IntoIterator<Item = i32>,
) -> Option<i32> {
    live_kafka_broker_ids
        .into_iter()
        .max_by_key(|&broker_id| rendezvous_rank(group_id, broker_id))
}

/// Deterministic 64-bit ATG child node / route hash derived via domain-tagged SHA-256.
///
/// Matches `broker_core::atg::derive_child_node_id` bit-for-bit.
#[inline]
pub fn derive_atg_child_node_id(
    parent_node_id: u64,
    branch_kind: AtgBranchKind,
    segment: &[u8],
) -> u64 {
    let mut hasher = digest::Context::new(&digest::SHA256);
    hasher.update(b"lakestream.atg.v1");
    hasher.update(&parent_node_id.to_be_bytes());
    hasher.update(&[branch_kind as u8]);
    hasher.update(&(segment.len() as u32).to_be_bytes());
    hasher.update(segment);
    let out = hasher.finish();
    u64::from_be_bytes(out.as_ref()[0..8].try_into().unwrap())
}

/// Resolve the configured ATG generalization threshold at `depth`, reusing the last element
/// at deeper levels (matches `broker_core::atg::AdaptiveTrieGeneralization::threshold_for_depth`).
#[inline]
pub fn atg_threshold_for_depth(thresholds: &[u32], depth: usize) -> u32 {
    if thresholds.is_empty() {
        return 0;
    }
    thresholds
        .get(depth)
        .copied()
        .unwrap_or_else(|| *thresholds.last().unwrap())
}

// ── Order-preserving binary key encoding ────────────────────────────────────

/// Encode signed `i32` into big-endian bytes preserving signed ascending order.
#[inline]
pub const fn encode_i32_ordered(v: i32) -> [u8; 4] {
    ((v as u32) ^ 0x8000_0000).to_be_bytes()
}

/// Decode signed `i32` from [`encode_i32_ordered`].
#[inline]
pub const fn decode_i32_ordered(bytes: [u8; 4]) -> i32 {
    (u32::from_be_bytes(bytes) ^ 0x8000_0000) as i32
}

/// Encode signed `i64` into big-endian bytes preserving signed ascending order.
#[inline]
pub const fn encode_i64_ordered(v: i64) -> [u8; 8] {
    ((v as u64) ^ 0x8000_0000_0000_0000).to_be_bytes()
}

/// Decode signed `i64` from [`encode_i64_ordered`].
#[inline]
pub const fn decode_i64_ordered(bytes: [u8; 8]) -> i64 {
    (u64::from_be_bytes(bytes) ^ 0x8000_0000_0000_0000) as i64
}

/// Append an order-preserving escaped/terminated variable-length byte component:
/// `0x00 -> 0x00 0xFF`, terminated by `0x00 0x00`.
pub fn push_escaped_bytes(out: &mut BytesMut, raw: &[u8]) {
    out.reserve(raw.len() + 2);
    for &b in raw {
        out.put_u8(b);
        if b == 0 {
            out.put_u8(0xFF);
        }
    }
    out.put_u8(0x00);
    out.put_u8(0x00);
}

/// Decode one escaped/terminated component from `input`, returning `(decoded, rest)`.
pub fn take_escaped_bytes(input: &[u8]) -> Option<(Bytes, &[u8])> {
    let mut out = BytesMut::new();
    let mut i = 0;
    while i < input.len() {
        let b = input[i];
        i += 1;
        if b == 0 {
            let next = *input.get(i)?;
            i += 1;
            match next {
                0x00 => return Some((out.freeze(), &input[i..])),
                0xFF => out.put_u8(0x00),
                _ => return None,
            }
        } else {
            out.put_u8(b);
        }
    }
    None
}

// ── Deterministic SHA-256 mutation fingerprinting ───────────────────────────

struct Hasher(digest::Context);

impl Hasher {
    fn new(domain: &[u8]) -> Self {
        let mut ctx = digest::Context::new(&digest::SHA256);
        ctx.update(domain);
        Self(ctx)
    }

    fn u8(&mut self, v: u8) {
        self.0.update(&[v]);
    }

    fn bool(&mut self, v: bool) {
        self.u8(u8::from(v));
    }

    fn u16(&mut self, v: u16) {
        self.0.update(&v.to_be_bytes());
    }

    fn u32(&mut self, v: u32) {
        self.0.update(&v.to_be_bytes());
    }

    fn u64(&mut self, v: u64) {
        self.0.update(&v.to_be_bytes());
    }

    fn i16(&mut self, v: i16) {
        self.0.update(&v.to_be_bytes());
    }

    fn i32(&mut self, v: i32) {
        self.0.update(&v.to_be_bytes());
    }

    fn i64(&mut self, v: i64) {
        self.0.update(&v.to_be_bytes());
    }

    fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len() as u32);
        self.0.update(b);
    }

    fn str(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }

    fn opt_str(&mut self, s: Option<&str>) {
        match s {
            Some(v) => {
                self.u8(1);
                self.str(v);
            }
            None => self.u8(0),
        }
    }

    fn uuid(&mut self, u: &uuid::Uuid) {
        self.0.update(u.as_bytes());
    }

    fn peer(&mut self, p: Peer) {
        self.i32(p.broker_id);
        self.u64(p.incarnation_id);
    }

    fn finish(self) -> [u8; 32] {
        self.0
            .finish()
            .as_ref()
            .try_into()
            .expect("SHA-256 digest is 32 bytes")
    }
}

/// Compute a canonical SHA-256 fingerprint over cluster, caller, expiry, operation, arguments,
/// and preconditions (excluding leader stamp, term, transport deadline, and forwarding).
///
/// Unordered sets (such as `CollectDeaths` candidates and binding filter sets) are sorted
/// canonically while ordered vectors (such as `CommitOffsets` entries) retain caller order.
pub fn mutation_fingerprint(cluster: &str, req: &BrokerMutateRequest) -> [u8; 32] {
    let mut h = Hasher::new(b"lakestream.pm.broker.fp.v1");
    h.str(cluster);
    h.uuid(&req.request_id);
    h.u64(req.valid_until_ms);
    match req.caller {
        BrokerCaller::Boot(boot_id) => {
            h.u8(1);
            h.uuid(&boot_id);
        }
        BrokerCaller::Registered(peer) => {
            h.u8(2);
            h.peer(peer);
        }
    }
    hash_mutation(&mut h, &req.op);
    h.finish()
}

fn hash_sorted_strings(h: &mut Hasher, items: &[String]) {
    let mut sorted: Vec<&str> = items.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    h.u32(sorted.len() as u32);
    for s in sorted {
        h.str(s);
    }
}

fn hash_cursor(h: &mut Hasher, cursor: &Option<super::BrokerCursor>) {
    match cursor {
        Some(c) => {
            h.u8(1);
            h.u8(c.scope);
            h.u64(c.read_version);
            h.bytes(&c.exclusive_last_key);
        }
        None => h.u8(0),
    }
}

fn hash_extent_policy(h: &mut Hasher, p: &super::TopicExtentPolicy) {
    h.u32(p.min_capacity);
    h.u32(p.max_capacity);
    h.bool(p.cache);
    h.u16(p.scale_factor);
    h.bool(p.enable_extent_pool);
}

fn hash_token(h: &mut Hasher, t: &super::CoordinatorToken) {
    h.str(&t.group_id);
    h.peer(t.peer);
    h.u64(t.coordinator_epoch);
}

fn hash_group_manifest(h: &mut Hasher, m: &GroupPayloadManifest) {
    h.bytes(m.upload_id.as_bytes());
    h.u8(m.format);
    h.u64(m.total_bytes);
    h.u32(m.chunk_count);
    h.0.update(&m.sha256);
}

fn hash_group_header(h: &mut Hasher, hdr: &super::GroupHeader) {
    h.str(&hdr.group_id);
    h.u8(hdr.state as u8);
    h.i32(hdr.generation_id);
    h.str(&hdr.protocol_type);
    h.str(&hdr.protocol_name);
    h.str(&hdr.leader_id);
    match &hdr.manifest {
        Some(m) => {
            h.u8(1);
            hash_group_manifest(h, m);
        }
        None => h.u8(0),
    }
}

fn hash_mutation(h: &mut Hasher, op: &BrokerMutation) {
    match op {
        BrokerMutation::Register {
            requested_id,
            observed_peer,
            incarnation_id,
            advertisement,
        } => {
            h.u8(1);
            match requested_id {
                Some(id) => {
                    h.u8(1);
                    h.i32(*id);
                }
                None => h.u8(0),
            }
            match observed_peer {
                Some(p) => {
                    h.u8(1);
                    h.peer(*p);
                }
                None => h.u8(0),
            }
            h.u64(*incarnation_id);
            h.str(&advertisement.host);
            h.u16(advertisement.kafka_port);
            h.u16(advertisement.mqtt_port);
            h.u16(advertisement.mesh_port);
            h.str(&advertisement.ps_endpoint);
            h.bool(advertisement.sqs_enabled);
            h.str(&advertisement.rack);
        }
        BrokerMutation::Renew { seq } => {
            h.u8(2);
            h.u64(*seq);
        }
        BrokerMutation::Stop => {
            h.u8(3);
        }
        BrokerMutation::ConfirmExpired { target } => {
            h.u8(4);
            h.peer(*target);
        }
        BrokerMutation::CollectDeaths { candidates } => {
            h.u8(5);
            let mut sorted: Vec<DeathCandidate> = candidates.clone();
            sorted.sort_unstable();
            h.u32(sorted.len() as u32);
            for c in sorted {
                h.i32(c.broker_id);
                h.u64(c.incarnation_id);
                h.u64(c.died_at_ms);
            }
        }
        BrokerMutation::BeginTopic {
            op_id,
            topic_id,
            spec,
        } => {
            h.u8(6);
            h.uuid(op_id);
            h.uuid(topic_id);
            h.str(&spec.name);
            h.i32(spec.num_partitions);
            h.i16(spec.replication_factor);
            h.u8(spec.storage_class);
            h.u8(spec.timestamp_type);
            h.i64(spec.retention_ms);
            h.i32(spec.max_message_bytes);
            h.u8(spec.mqtt_partition_strategy);
            hash_extent_policy(h, &spec.extent_policy);
            h.str(&spec.default_filter);
            hash_sorted_strings(h, &spec.initial_custom_filters);
            match spec.staged_bindings_gen {
                Some(g) => {
                    h.u8(1);
                    h.u64(g);
                }
                None => h.u8(0),
            }
        }
        BrokerMutation::RecordPartition {
            op_id,
            topic_id,
            partition_idx,
            stream_id,
        } => {
            h.u8(7);
            h.uuid(op_id);
            h.uuid(topic_id);
            h.i32(*partition_idx);
            h.u32(*stream_id);
        }
        BrokerMutation::PublishTopic {
            op_id,
            topic_id,
            bindings_gen,
        } => {
            h.u8(8);
            h.uuid(op_id);
            h.uuid(topic_id);
            h.u64(*bindings_gen);
        }
        BrokerMutation::ChangeBindings {
            topic_id,
            expected_bindings_version,
            change,
        } => {
            h.u8(9);
            h.uuid(topic_id);
            h.u64(*expected_bindings_version);
            match change {
                BindingChange::Set(v) => {
                    h.u8(1);
                    hash_sorted_strings(h, v);
                }
                BindingChange::Add(v) => {
                    h.u8(2);
                    hash_sorted_strings(h, v);
                }
                BindingChange::Subtract(v) => {
                    h.u8(3);
                    hash_sorted_strings(h, v);
                }
                BindingChange::Clear => h.u8(4),
                BindingChange::CommitStaged { bindings_gen } => {
                    h.u8(5);
                    h.u64(*bindings_gen);
                }
            }
        }
        BrokerMutation::SetPartitionStrategy {
            topic_id,
            expected_topic_version,
            strategy,
        } => {
            h.u8(10);
            h.uuid(topic_id);
            h.u64(*expected_topic_version);
            h.u8(*strategy);
        }
        BrokerMutation::AbortTopic {
            op_id,
            topic_id,
            expected_topic_version,
        } => {
            h.u8(11);
            h.uuid(op_id);
            h.uuid(topic_id);
            h.u64(*expected_topic_version);
        }
        BrokerMutation::BeginDelete {
            op_id,
            topic_id,
            expected_topic_version,
        } => {
            h.u8(12);
            h.uuid(op_id);
            h.uuid(topic_id);
            h.u64(*expected_topic_version);
        }
        BrokerMutation::RecordCreatesClosed {
            op_id,
            topic_id,
            token,
        } => {
            h.u8(13);
            h.uuid(op_id);
            h.uuid(topic_id);
            h.uuid(&token.namespace_id);
            h.u64(token.provision_seq);
        }
        BrokerMutation::RecordStreamRemoved {
            op_id,
            topic_id,
            partition_idx,
            stream_id,
        } => {
            h.u8(14);
            h.uuid(op_id);
            h.uuid(topic_id);
            h.i32(*partition_idx);
            match stream_id {
                Some(id) => {
                    h.u8(1);
                    h.u32(*id);
                }
                None => h.u8(0),
            }
        }
        BrokerMutation::PurgeTopicPage {
            op_id,
            topic_id,
            cursor,
        } => {
            h.u8(15);
            h.uuid(op_id);
            h.uuid(topic_id);
            hash_cursor(h, cursor);
        }
        BrokerMutation::FinishDelete { op_id, topic_id } => {
            h.u8(16);
            h.uuid(op_id);
            h.uuid(topic_id);
        }
        BrokerMutation::StepAtg {
            parent_node_id,
            namespace,
            depth,
            segment,
        } => {
            h.u8(17);
            h.u64(*parent_node_id);
            h.u8(*namespace as u8);
            h.u16(*depth);
            h.str(segment);
        }
        BrokerMutation::BeginAtgStream {
            parent_node_id,
            route_hash,
            route_pattern,
            spec,
        } => {
            h.u8(18);
            h.u64(*parent_node_id);
            h.u64(*route_hash);
            h.str(route_pattern);
            h.u8(spec.replication_factor);
            h.u8(spec.storage_class);
            h.u8(spec.timestamp_type);
            hash_extent_policy(h, &spec.extent_policy);
        }
        BrokerMutation::PublishAtgStream {
            parent_node_id,
            route_hash,
            stream_id,
        } => {
            h.u8(19);
            h.u64(*parent_node_id);
            h.u64(*route_hash);
            h.u32(*stream_id);
        }
        BrokerMutation::AcquireGroup {
            group_id,
            kafka_epoch,
            expected_claim_epoch,
        } => {
            h.u8(20);
            h.str(group_id);
            h.u64(*kafka_epoch);
            match expected_claim_epoch {
                Some(e) => {
                    h.u8(1);
                    h.u64(*e);
                }
                None => h.u8(0),
            }
        }
        BrokerMutation::BeginGroupUpload {
            token,
            base_version,
            persist_seq,
            upload_id,
        } => {
            h.u8(28);
            hash_token(h, token);
            h.u64(*base_version);
            h.u64(*persist_seq);
            h.bytes(upload_id.as_bytes());
        }
        BrokerMutation::AbortGroupUpload { token, upload_id } => {
            h.u8(29);
            hash_token(h, token);
            h.bytes(upload_id.as_bytes());
        }
        BrokerMutation::PutGroupSnapshot {
            token,
            base_version,
            persist_seq,
            state_version,
            header,
            members,
        } => {
            h.u8(21);
            hash_token(h, token);
            h.u64(*base_version);
            h.u64(*persist_seq);
            h.u64(*state_version);
            hash_group_header(h, header);
            let mut sorted: Vec<&GroupMemberDescriptor> = members.iter().collect();
            sorted.sort_by(|a, b| a.member_id.as_bytes().cmp(b.member_id.as_bytes()));
            h.u32(sorted.len() as u32);
            for m in sorted {
                h.str(&m.member_id);
                h.opt_str(m.group_instance_id.as_deref());
                h.str(&m.client_id);
                h.str(&m.client_host);
                h.i32(m.session_timeout_ms);
                h.i32(m.rebalance_timeout_ms);
                h.u8(u8::from(m.sub_meta_present));
                h.u64(m.sub_meta_offset);
                h.u32(m.sub_meta_len);
                h.u8(u8::from(m.assignment_present));
                h.u64(m.assignment_offset);
                h.u32(m.assignment_len);
            }
        }
        BrokerMutation::AckGroupUploadRetired { upload_id } => {
            h.u8(30);
            h.bytes(upload_id.as_bytes());
        }
        BrokerMutation::CommitOffsets {
            token,
            group_version,
            expected_offset_revision,
            generation_id,
            member_id,
            group_instance_id,
            entries,
        } => {
            h.u8(22);
            hash_token(h, token);
            h.u64(*group_version);
            h.u64(*expected_offset_revision);
            h.i32(*generation_id);
            h.str(member_id);
            h.opt_str(group_instance_id.as_deref());
            // Preserve caller order (including duplicates) per Section 2 & 6.
            h.u32(entries.len() as u32);
            for e in entries {
                hash_offset_item(h, e);
            }
        }
        BrokerMutation::ReserveProducerBlock => {
            h.u8(23);
        }
        BrokerMutation::RecordRoutesCleared { target, died_at_ms } => {
            h.u8(24);
            h.peer(*target);
            h.u64(*died_at_ms);
        }
        BrokerMutation::BeginVersion(req) => {
            h.u8(26);
            h.bytes(&req.owner_key);
            h.u8(req.kind as u8);
            h.u64(req.base_version);
            h.u32(req.expected_records);
            h.u64(req.expected_bytes);
            match &req.coordinator_token {
                Some(t) => {
                    h.u8(1);
                    hash_token(h, t);
                }
                None => h.u8(0),
            }
            match req.operation_id {
                Some(op) => {
                    h.u8(1);
                    h.uuid(&op);
                }
                None => h.u8(0),
            }
            h.bool(req.is_create);
            h.opt_str(req.default_filter.as_deref());
        }
        BrokerMutation::PutPart(req) => {
            h.u8(27);
            h.bytes(&req.owner_key);
            h.u8(req.kind as u8);
            h.u64(req.staged_version);
            h.u32(req.ordinal);
            h.u32(req.records_in_part);
            h.0.update(&req.payload_sha256);
            h.bytes(&req.payload);
            h.u32(req.filters.len() as u32);
            for f in &req.filters {
                h.str(f);
            }
        }
        BrokerMutation::CommitVersion(req) => {
            h.u8(28);
            h.bytes(&req.owner_key);
            h.u8(req.kind as u8);
            h.u64(req.staged_version);
            h.u64(req.base_version);
            h.0.update(&req.total_sha256);
            match &req.coordinator_token {
                Some(t) => {
                    h.u8(1);
                    hash_token(h, t);
                }
                None => h.u8(0),
            }
            match req.state_version {
                Some(v) => {
                    h.u8(1);
                    h.u64(v);
                }
                None => h.u8(0),
            }
            match &req.group_header {
                Some(hdr) => {
                    h.u8(1);
                    hash_group_header(h, hdr);
                }
                None => h.u8(0),
            }
        }
        BrokerMutation::AbortVersion(req) => {
            h.u8(29);
            h.bytes(&req.owner_key);
            h.u8(req.kind as u8);
            h.u64(req.staged_version);
        }
    }
}

fn hash_offset_item(h: &mut Hasher, e: &OffsetCommitItem) {
    h.uuid(&e.topic_id);
    h.i32(e.partition);
    h.i64(e.offset);
    h.i32(e.leader_epoch);
    h.str(&e.metadata);
}
