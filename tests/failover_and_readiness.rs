//! Regression integration tests for failover, epoch readiness, fallback sealing,
//! and read consistency.

#[path = "failover_and_readiness/fallback_seal_and_slow_primary.rs"]
mod fallback_seal_and_slow_primary;
#[path = "failover_and_readiness/helpers.rs"]
mod helpers;
#[path = "failover_and_readiness/proactive_failover_and_restart.rs"]
mod proactive_failover_and_restart;
#[path = "failover_and_readiness/read_consistency_and_commit.rs"]
mod read_consistency_and_commit;
#[path = "failover_and_readiness/readiness_and_registration.rs"]
mod readiness_and_registration;
mod support;
