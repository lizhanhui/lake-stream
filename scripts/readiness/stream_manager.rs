//! Test-only daemon. Reuse the production entry point without modifying it.
mod control;
mod daemon {
    include!("../../components/stream-manager/src/main.rs");
    pub(super) fn run() {
        main();
    }
}

fn main() {
    control::install("sm");
    daemon::run();
}
