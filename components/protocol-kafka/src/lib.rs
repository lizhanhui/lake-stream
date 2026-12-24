//! Stateless Kafka wire protocol server for LakeStream's unified broker.

pub mod admin_client;
pub mod codec;
pub mod dispatch;
pub mod envelope;
pub mod error_codes;
pub mod errors;
pub mod forward;
pub mod handlers;
pub mod middleware;
pub mod server;

pub use server::KafkaServer;
