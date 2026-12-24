use snafu::prelude::*;
use snafu_virtstack::stack_trace_debug;

use crate::types::{Epoch, ErrorCode, ExtentId, Offset, StreamId};

/// Errors returned by the storage system.
///
/// Uses SNAFU with virtual stack traces: each variant carries an implicit
/// `location` field that captures file:line:column at the `.context()` call site.
/// When errors propagate through multiple layers, `#[stack_trace_debug]` formats
/// the full propagation path — no system backtrace overhead.
#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum StorageError {
    // ── Protocol / frame errors ──────────────────────────────────────────
    #[snafu(display("invalid frame: {message}"))]
    InvalidFrame {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("unknown opcode: 0x{opcode:02X}"))]
    UnknownOpcode {
        opcode: u8,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    // ── Domain errors ────────────────────────────────────────────────────
    #[snafu(display("unknown stream: {stream_id}"))]
    UnknownStream {
        stream_id: StreamId,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("invalid offset: stream {stream_id}, requested {requested}, max {max}"))]
    InvalidOffset {
        stream_id: StreamId,
        requested: Offset,
        max: Offset,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("epoch sealed: stream {stream_id}, epoch {epoch}, extent {extent_id}"))]
    EpochSealed {
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("extent immutable: {extent_id}"))]
    ExtentImmutable {
        extent_id: ExtentId,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("extent full: {extent_id}"))]
    ExtentFull {
        extent_id: ExtentId,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("epoch stale: stream {stream_id}, epoch {epoch}"))]
    EpochStale {
        stream_id: StreamId,
        epoch: Epoch,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("not primary: stream {stream_id}, epoch {epoch}"))]
    NotPrimary {
        stream_id: StreamId,
        epoch: Epoch,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("out of order sequence on stream {stream_id}: {message}"))]
    OutOfOrderSequence {
        stream_id: StreamId,
        trim_offset: u64,
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("invalid producer epoch on stream {stream_id}: {message}"))]
    InvalidProducerEpoch {
        stream_id: StreamId,
        trim_offset: u64,
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("writer fenced on managed WAL stream {stream_id}: {message}"))]
    WriterFenced {
        stream_id: StreamId,
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("unknown producer id on stream {stream_id}: {message}"))]
    UnknownProducerId {
        stream_id: StreamId,
        trim_offset: u64,
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display(
        "replication timeout on stream {stream_id} (epoch {epoch}, extent {extent_id})"
    ))]
    ReplicationTimeout {
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display(
        "timed out waiting for stream {stream_id} to become ready after {timeout_ms}ms"
    ))]
    StreamReadyTimeout {
        stream_id: StreamId,
        timeout_ms: u128,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("invalid request: {message}"))]
    InvalidRequest {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("payload too large: {message}"))]
    PayloadTooLarge {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("resource exhausted: {message}"))]
    ResourceExhausted {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("node shutting down: {message}"))]
    NodeShuttingDown {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("unknown node: {message}"))]
    UnknownNode {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display(
        "seal required on stream {stream_id} (epoch {epoch}, extent {extent_id}): {message}"
    ))]
    SealRequired {
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("stream already exists: {stream_name}"))]
    StreamAlreadyExists {
        stream_name: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display(
        "replication gap: extent {extent_id}, expected offset {expected_offset}, received {received_offset}"
    ))]
    ReplicationGap {
        extent_id: ExtentId,
        expected_offset: Offset,
        received_offset: Offset,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display(
        "replication position mismatch: extent {extent_id}, expected byte position {expected_byte_pos}, received {received_byte_pos}"
    ))]
    ReplicationPositionMismatch {
        extent_id: ExtentId,
        expected_byte_pos: u64,
        received_byte_pos: u64,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    // ── Database errors (wraps sqlx::Error) ──────────────────────────────
    #[snafu(display("database error: {message}: {error}"))]
    Database {
        message: String,
        #[snafu(source)]
        error: sqlx::Error,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    // ── Migration errors (refinery / mysql_async — heterogeneous sources) ─
    #[snafu(display("migration error: {message}"))]
    Migration {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    // ── Network / connection errors ──────────────────────────────────────
    #[snafu(display("network error: {message}"))]
    Network {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    // ── I/O errors (wraps std::io::Error) ────────────────────────────────
    #[snafu(display("I/O error: {message}"))]
    Io {
        message: String,
        #[snafu(source)]
        error: std::io::Error,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    // ── Catch-all for truly unclassifiable errors ────────────────────────
    #[snafu(display("{message}"))]
    Internal {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },
}

impl StorageError {
    /// Map this error to the corresponding LakeStream RPC wire [`ErrorCode`].
    pub fn wire_error_code(&self) -> ErrorCode {
        match self {
            StorageError::UnknownStream { .. } => ErrorCode::UnknownStream,
            StorageError::InvalidOffset { .. } => ErrorCode::InvalidOffset,
            StorageError::EpochSealed { .. } | StorageError::ExtentImmutable { .. } => {
                ErrorCode::EpochSealed
            }
            StorageError::EpochStale { .. } => ErrorCode::EpochStale,
            StorageError::NotPrimary { .. } => ErrorCode::NotPrimary,
            StorageError::OutOfOrderSequence { .. } => ErrorCode::OutOfOrderSequence,
            StorageError::InvalidProducerEpoch { .. } => ErrorCode::InvalidProducerEpoch,
            StorageError::UnknownProducerId { .. } => ErrorCode::UnknownProducerId,
            StorageError::ReplicationTimeout { .. } => ErrorCode::ReplicationTimeout,
            StorageError::InvalidFrame { .. }
            | StorageError::UnknownOpcode { .. }
            | StorageError::InvalidRequest { .. } => ErrorCode::InvalidRequest,
            StorageError::PayloadTooLarge { .. } => ErrorCode::PayloadTooLarge,
            StorageError::StreamReadyTimeout { .. } | StorageError::ResourceExhausted { .. } => {
                ErrorCode::ResourceExhausted
            }
            StorageError::NodeShuttingDown { .. } => ErrorCode::NodeShuttingDown,
            StorageError::UnknownNode { .. } => ErrorCode::UnknownNode,
            StorageError::SealRequired { .. } => ErrorCode::SealRequired,
            StorageError::StreamAlreadyExists { .. } => ErrorCode::StreamAlreadyExists,
            StorageError::WriterFenced { .. } => ErrorCode::WriterFenced,
            _ => ErrorCode::InternalError,
        }
    }
}

/// Required by `tokio_util::codec::Decoder::Error` and `Encoder::Error`.
/// Wraps `io::Error` into the `Io` variant with a generic message.
impl From<std::io::Error> for StorageError {
    #[track_caller]
    fn from(error: std::io::Error) -> Self {
        let message = error.to_string();
        StorageError::Io {
            message,
            error,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use snafu_virtstack::StackError;

    #[test]
    fn stack_trace_debug_formats_external_io_error() {
        let io_err = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "pipe closed");
        let err = StorageError::from(io_err);
        let debug = format!("{err:?}");
        assert!(
            debug.starts_with("0: I/O error: pipe closed, at "),
            "{debug}"
        );
        assert!(debug.contains("\n1: "), "{debug}");
        assert!(debug.contains("BrokenPipe"), "{debug}");
        assert!(err.next().is_none());
        assert!(!err.transparent());
    }
}
