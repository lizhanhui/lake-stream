fn main() {
    // Cargo's --all-features (including coverage builds) is not a test-farm opt-in.
    println!("cargo:rustc-check-cfg=cfg(lake_test_hooks)");
    println!("cargo:rerun-if-env-changed=LAKE_BUILD_TEST_HOOKS");
    if cfg!(feature = "fault-injection")
        && std::env::var("LAKE_BUILD_TEST_HOOKS").as_deref() == Ok("1")
    {
        println!("cargo:rustc-cfg=lake_test_hooks");
    }
}
