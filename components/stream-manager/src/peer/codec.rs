use bytes::Bytes;

use crate::metadata::raft::fb::lake_stream::sm_raft as fb;

pub const RAFT_RPC_APPEND_ENTRIES: u8 = 0;
pub const RAFT_RPC_VOTE: u8 = 1;
pub const RAFT_RPC_PRE_VOTE: u8 = 2;
pub const RAFT_RPC_TRANSFER_LEADER: u8 = 3;

pub fn encode_forward_frame_req(peer_req_id: u64, hop_count: u8, raw_frame: &[u8]) -> Bytes {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(64 + raw_frame.len());
    let data = b.create_vector(raw_frame);
    let msg = fb::ForwardFrameReq::create(
        &mut b,
        &fb::ForwardFrameReqArgs {
            hop_count,
            raw_frame: Some(data),
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::ForwardFrameReq,
        msg.as_union_value(),
    )
}

pub fn encode_forward_frame_resp(
    peer_req_id: u64,
    raw_frame: Option<&[u8]>,
    leader_hint: Option<&str>,
    error_msg: Option<&str>,
) -> Bytes {
    let cap = 96
        + raw_frame.map_or(0, <[u8]>::len)
        + leader_hint.map_or(0, str::len)
        + error_msg.map_or(0, str::len);
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
    let frame_off = raw_frame.map(|d| b.create_vector(d));
    let hint_off = leader_hint.map(|s| b.create_string(s));
    let err_off = error_msg.map(|s| b.create_string(s));
    let msg = fb::ForwardFrameResp::create(
        &mut b,
        &fb::ForwardFrameRespArgs {
            raw_frame: frame_off,
            has_leader_hint: leader_hint.is_some(),
            leader_peer_addr: hint_off,
            error_msg: err_off,
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::ForwardFrameResp,
        msg.as_union_value(),
    )
}

pub fn encode_propose_cmd_req(peer_req_id: u64, hop_count: u8, stamped_cmd: &[u8]) -> Bytes {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(64 + stamped_cmd.len());
    let cmd_off = b.create_vector(stamped_cmd);
    let msg = fb::ProposeCmdReq::create(
        &mut b,
        &fb::ProposeCmdReqArgs {
            hop_count,
            stamped_cmd: Some(cmd_off),
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::ProposeCmdReq,
        msg.as_union_value(),
    )
}

pub fn encode_propose_cmd_resp(
    peer_req_id: u64,
    ok: bool,
    response_json: Option<&[u8]>,
    leader_hint: Option<&str>,
    error_code: u8,
    error_msg: Option<&str>,
) -> Bytes {
    let cap = 96
        + response_json.map_or(0, <[u8]>::len)
        + leader_hint.map_or(0, str::len)
        + error_msg.map_or(0, str::len);
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
    let resp_off = response_json.map(|d| b.create_vector(d));
    let hint_off = leader_hint.map(|s| b.create_string(s));
    let err_off = error_msg.map(|s| b.create_string(s));
    let msg = fb::ProposeCmdResp::create(
        &mut b,
        &fb::ProposeCmdRespArgs {
            ok,
            response_json: resp_off,
            has_leader_hint: leader_hint.is_some(),
            leader_peer_addr: hint_off,
            error_code,
            error_msg: err_off,
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::ProposeCmdResp,
        msg.as_union_value(),
    )
}

pub fn encode_drain_safety_req(peer_req_id: u64, exclude_node_id: Option<&str>) -> Bytes {
    let mut b =
        flatbuffers::FlatBufferBuilder::with_capacity(64 + exclude_node_id.map_or(0, str::len));
    let ex_off = exclude_node_id.map(|s| b.create_string(s));
    let msg = fb::DrainSafetyReq::create(
        &mut b,
        &fb::DrainSafetyReqArgs {
            exclude_node_id: ex_off,
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::DrainSafetyReq,
        msg.as_union_value(),
    )
}

pub fn encode_drain_safety_resp(
    peer_req_id: u64,
    ok: bool,
    at_risk_sealed: u64,
    under_replicated_active: u64,
    leader_hint: Option<&str>,
    error_msg: Option<&str>,
) -> Bytes {
    let cap = 96 + leader_hint.map_or(0, str::len) + error_msg.map_or(0, str::len);
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
    let hint_off = leader_hint.map(|s| b.create_string(s));
    let err_off = error_msg.map(|s| b.create_string(s));
    let msg = fb::DrainSafetyResp::create(
        &mut b,
        &fb::DrainSafetyRespArgs {
            ok,
            at_risk_sealed,
            under_replicated_active,
            has_leader_hint: leader_hint.is_some(),
            leader_peer_addr: hint_off,
            error_msg: err_off,
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::DrainSafetyResp,
        msg.as_union_value(),
    )
}

pub fn encode_raft_rpc_req(peer_req_id: u64, kind: u8, payload_json: &[u8]) -> Bytes {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(64 + payload_json.len());
    let payload_off = b.create_vector(payload_json);
    let msg = fb::RaftRpcReq::create(
        &mut b,
        &fb::RaftRpcReqArgs {
            kind,
            payload_json: Some(payload_off),
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::RaftRpcReq,
        msg.as_union_value(),
    )
}

pub fn encode_raft_rpc_resp(
    peer_req_id: u64,
    ok: bool,
    payload_json: Option<&[u8]>,
    error_msg: Option<&str>,
) -> Bytes {
    let cap = 64 + payload_json.map_or(0, <[u8]>::len) + error_msg.map_or(0, str::len);
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
    let payload_off = payload_json.map(|d| b.create_vector(d));
    let err_off = error_msg.map(|s| b.create_string(s));
    let msg = fb::RaftRpcResp::create(
        &mut b,
        &fb::RaftRpcRespArgs {
            ok,
            payload_json: payload_off,
            error_msg: err_off,
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::RaftRpcResp,
        msg.as_union_value(),
    )
}

/// Parameters for one streaming Raft snapshot chunk transfer.
#[derive(Debug, Clone, Copy)]
pub struct SnapshotChunk<'a> {
    pub transfer_id: u64,
    pub vote_json: &'a [u8],
    pub meta_json: &'a [u8],
    pub offset: u64,
    pub data: &'a [u8],
    pub done: bool,
    pub total_bytes: u64,
}

pub fn encode_snapshot_chunk_req(peer_req_id: u64, chunk: &SnapshotChunk<'_>) -> Bytes {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(
        128 + chunk.vote_json.len() + chunk.meta_json.len() + chunk.data.len(),
    );
    let vote_off = b.create_vector(chunk.vote_json);
    let meta_off = b.create_vector(chunk.meta_json);
    let data_off = b.create_vector(chunk.data);
    let msg = fb::SnapshotChunkReq::create(
        &mut b,
        &fb::SnapshotChunkReqArgs {
            transfer_id: chunk.transfer_id,
            vote_json: Some(vote_off),
            meta_json: Some(meta_off),
            offset: chunk.offset,
            data: Some(data_off),
            done: chunk.done,
            total_bytes: chunk.total_bytes,
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::SnapshotChunkReq,
        msg.as_union_value(),
    )
}

pub fn encode_snapshot_chunk_resp(
    peer_req_id: u64,
    ok: bool,
    payload_json: Option<&[u8]>,
    error_msg: Option<&str>,
) -> Bytes {
    let cap = 64 + payload_json.map_or(0, <[u8]>::len) + error_msg.map_or(0, str::len);
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
    let payload_off = payload_json.map(|d| b.create_vector(d));
    let err_off = error_msg.map(|s| b.create_string(s));
    let msg = fb::SnapshotChunkResp::create(
        &mut b,
        &fb::SnapshotChunkRespArgs {
            ok,
            payload_json: payload_off,
            error_msg: err_off,
        },
    );
    finish_envelope(
        b,
        peer_req_id,
        fb::PeerMsg::SnapshotChunkResp,
        msg.as_union_value(),
    )
}

pub fn encode_ping_req(peer_req_id: u64) -> Bytes {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(64);
    let msg = fb::PingReq::create(&mut b, &fb::PingReqArgs {});
    finish_envelope(b, peer_req_id, fb::PeerMsg::PingReq, msg.as_union_value())
}

pub fn encode_ping_resp(peer_req_id: u64, ok: bool, error_msg: Option<&str>) -> Bytes {
    let cap = 64 + error_msg.map_or(0, str::len);
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(cap);
    let err_off = error_msg.map(|s| b.create_string(s));
    let msg = fb::PingResp::create(
        &mut b,
        &fb::PingRespArgs {
            ok,
            error_msg: err_off,
        },
    );
    finish_envelope(b, peer_req_id, fb::PeerMsg::PingResp, msg.as_union_value())
}

fn finish_envelope<'a>(
    mut b: flatbuffers::FlatBufferBuilder<'a>,
    peer_req_id: u64,
    msg_type: fb::PeerMsg,
    msg: flatbuffers::WIPOffset<flatbuffers::UnionWIPOffset>,
) -> Bytes {
    let env = fb::PeerEnvelope::create(
        &mut b,
        &fb::PeerEnvelopeArgs {
            peer_req_id,
            msg_type,
            msg: Some(msg),
        },
    );
    b.finish(env, None);
    Bytes::copy_from_slice(b.finished_data())
}
