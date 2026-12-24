//! Kafka wire protocol error types with SNAFU virtual stack traces.

use broker_core::errors::BrokerError;
use kafka_protocol::messages::ApiKey;
use snafu::{Location, Snafu};
use snafu_virtstack::stack_trace_debug;

/// Unified error type for Kafka wire decoding, encoding, forwarding, and middleware.
#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum KafkaError {
    #[snafu(display(
        "unsupported kafka version for {api_key:?}: v{api_version} (not in SUPPORTED_APIS)"
    ))]
    UnsupportedVersion {
        api_key: ApiKey,
        api_version: i16,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("unsupported kafka api_key {api_key}"))]
    UnsupportedApiKey {
        api_key: i16,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("malformed kafka frame: {message}"))]
    MalformedFrame {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("kafka wire codec error: {message}"))]
    WireCodec {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("kafka forward {op} timeout to {target_addr}"))]
    ForwardTimeout {
        target_addr: String,
        op: &'static str,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("kafka I/O error: {error}"))]
    Io {
        #[snafu(source)]
        error: std::io::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("broker error: {source}"))]
    Broker {
        #[snafu(source)]
        source: BrokerError,
        #[snafu(implicit)]
        location: Location,
    },
}

pub type Result<T> = std::result::Result<T, KafkaError>;

#[track_caller]
pub(crate) fn wire_codec_error(err: impl std::fmt::Display) -> KafkaError {
    WireCodecSnafu {
        message: err.to_string(),
    }
    .build()
}

impl From<std::io::Error> for KafkaError {
    #[track_caller]
    fn from(error: std::io::Error) -> Self {
        KafkaError::Io {
            error,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

impl From<BrokerError> for KafkaError {
    #[track_caller]
    fn from(source: BrokerError) -> Self {
        KafkaError::Broker {
            source,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kafka_error_chains_broker_error_virtual_stack() {
        let broker_err = broker_core::errors::UnknownTopicSnafu { topic: "orders" }.build();
        let kafka_err: KafkaError = broker_err.into();
        let debug = format!("{kafka_err:?}");
        assert!(debug.contains("0: broker error:"));
        assert!(debug.contains("1: unknown topic: orders, at "));
        assert!(debug.contains("errors.rs:"));
    }
}
