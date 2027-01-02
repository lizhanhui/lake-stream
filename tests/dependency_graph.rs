//! Permanent dependency graph isolation assertion for the workspace.
//!
//! Invokes `scripts/check_dep_graph.py` (both its fixture self-test and the live
//! `cargo metadata --locked` check across every non-manager workspace package).

use std::path::Path;
use std::process::Command;

#[test]
fn non_manager_workspace_packages_cannot_reach_db_raft_or_manager_crates() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let script = manifest_dir.join("scripts/check_dep_graph.py");

    let self_test = Command::new("python3")
        .arg(&script)
        .arg("--self-test")
        .output()
        .expect("run scripts/check_dep_graph.py --self-test");
    assert!(
        self_test.status.success(),
        "dep-graph self-test failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&self_test.stdout),
        String::from_utf8_lossy(&self_test.stderr),
    );

    let check = Command::new("python3")
        .arg(&script)
        .arg("--manifest-path")
        .arg(manifest_dir.join("Cargo.toml"))
        .output()
        .expect("run scripts/check_dep_graph.py");
    assert!(
        check.status.success(),
        "dep-graph isolation check failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&check.stdout),
        String::from_utf8_lossy(&check.stderr),
    );
}
