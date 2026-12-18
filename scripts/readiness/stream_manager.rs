//! Test-only daemon. Reuse the production entry point without modifying it.
mod control;
mod daemon {
    include!("../../src/bin/stream-manager.rs");
    pub(super) fn run() {
        main();
    }
}

fn main() {
    control::install("sm");
    daemon::run();
}
