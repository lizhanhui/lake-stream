//! Integration tests for graceful ExtentNode decommissioning, isolation API,
//! `SIGTERM` self-isolation, proactive self-healing, C1/C2/I2/I3 regressions,
//! and the `lsctl` admin CLI.

#[path = "node_isolation_integration/graceful_drain_and_unisolate.rs"]
mod graceful_drain_and_unisolate;
#[path = "node_isolation_integration/helpers.rs"]
mod helpers;
#[path = "node_isolation_integration/panic_isolation_and_lsctl.rs"]
mod panic_isolation_and_lsctl;
#[path = "node_isolation_integration/proactive_heal_core.rs"]
mod proactive_heal_core;
#[path = "node_isolation_integration/proactive_heal_rf_and_wakeup.rs"]
mod proactive_heal_rf_and_wakeup;
#[path = "node_isolation_integration/quorum_and_reexpand.rs"]
mod quorum_and_reexpand;
#[path = "node_isolation_integration/seal_pruning_and_drain_safety.rs"]
mod seal_pruning_and_drain_safety;
#[path = "node_isolation_integration/sigterm_and_shutdown_durability.rs"]
mod sigterm_and_shutdown_durability;
mod support;
