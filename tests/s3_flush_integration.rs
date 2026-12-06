//! S3 flush integration tests.
//!
//! Configure via standard AWS env vars (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
//! `AWS_ENDPOINT_URL`, `AWS_REGION`, `AWS_S3_ADDRESSING_STYLE=path`, `S3_BUCKET`) or via
//! `AWS_PROFILE` backed by `~/.aws/config` and `~/.aws/credentials`.

#[path = "s3_flush_integration/cold_reads_and_eviction.rs"]
mod cold_reads_and_eviction;
#[path = "s3_flush_integration/helpers.rs"]
mod helpers;
#[path = "s3_flush_integration/primary_and_dr_flush.rs"]
mod primary_and_dr_flush;
#[path = "s3_flush_integration/shutdown_and_rolling_restart.rs"]
mod shutdown_and_rolling_restart;
mod support;
