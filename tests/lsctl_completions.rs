//! Integration tests for `lsctl completions` shell completion generation.

use std::process::Command;

fn run_lsctl(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_lsctl"))
        .args(args)
        .output()
        .expect("failed to execute lsctl")
}

#[test]
fn completions_generate_scripts_for_supported_shells() {
    let cases = [
        ("bash", "complete -F _lsctl"),
        ("zsh", "#compdef lsctl"),
        ("fish", "complete -c lsctl"),
    ];
    for (shell, marker) in cases {
        let out = run_lsctl(&["completions", shell]);
        assert!(
            out.status.success(),
            "lsctl completions {shell} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains(marker),
            "lsctl completions {shell} missing {marker:?}: {stdout}"
        );
        assert!(
            stdout.contains("describe"),
            "lsctl completions {shell} missing subcommands: {stdout}"
        );
    }
}
