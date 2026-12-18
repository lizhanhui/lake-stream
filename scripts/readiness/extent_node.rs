//! Test-only daemon. Reuse the production entry point without modifying it.
mod control;
mod daemon {
    include!("../../src/bin/extent-node.rs");
    pub(super) fn run() {
        main();
    }
}

fn main() {
    control::install("en");
    daemon::run();
}
