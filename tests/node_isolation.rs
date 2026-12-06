//! Integration tests for graceful ExtentNode decommissioning, isolation API,
//! `SIGTERM` self-isolation, proactive self-healing, C1/C2/I2/I3 regressions,
//! and the `lsctl` admin CLI.

#[path = "node_isolation/graceful_drain_and_unisolate.rs"]
mod graceful_drain_and_unisolate;
#[path = "node_isolation/helpers.rs"]
mod helpers;
#[path = "node_isolation/panic_isolation_and_lsctl.rs"]
mod panic_isolation_and_lsctl;
#[path = "node_isolation/proactive_heal_core.rs"]
mod proactive_heal_core;
#[path = "node_isolation/proactive_heal_rf_and_wakeup.rs"]
mod proactive_heal_rf_and_wakeup;
#[path = "node_isolation/quorum_and_reexpand.rs"]
mod quorum_and_reexpand;
#[path = "node_isolation/seal_pruning_and_drain_safety.rs"]
mod seal_pruning_and_drain_safety;
#[path = "node_isolation/sigterm_and_shutdown_durability.rs"]
mod sigterm_and_shutdown_durability;
mod support;
