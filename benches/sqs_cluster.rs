//! External-cluster benchmark, using the pinned boto3 client (no server SDK dependency).
//! See tests/sqs/sdk/README.md for setup and the separate, fixture-owned fault suite.
//! Preview the P9 matrix without credentials or a cluster before sizing the run:
//! cargo bench --locked --bench sqs_cluster -- --matrix --dry-run
//! cargo bench --locked --bench sqs_cluster -- --clients 32 --batch 10 --queues 1 --calls 500

use std::env;
use std::path::Path;
use std::process::{Command, ExitCode};

fn main() -> ExitCode {
    // A harness-free bench is also run by cargo test --all-targets.
    if !env::args_os().any(|arg| arg == "--bench") {
        return ExitCode::SUCCESS;
    }
    let args = env::args_os().skip(1).filter(|arg| arg != "--bench");
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sqs/sdk/workload.py");
    let python = env::var_os("LAKE_SQS_PYTHON").unwrap_or_else(|| "python3".into());
    match Command::new(python)
        .arg("-B")
        .arg(script)
        .args(args)
        .status()
    {
        Ok(status) if status.success() => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("Cannot launch SQS SDK workload: {error}");
            ExitCode::FAILURE
        }
    }
}
