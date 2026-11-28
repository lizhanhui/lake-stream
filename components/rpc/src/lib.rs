pub mod codec;
pub mod frame;
pub mod payload;
pub mod vectored;

#[allow(
    dead_code,
    unused_imports,
    non_snake_case,
    non_camel_case_types,
    unsafe_op_in_unsafe_fn,
    mismatched_lifetime_syntaxes,
    clippy::all
)]
pub mod fb {
    include!(concat!(env!("OUT_DIR"), "/flatbuffers/mod.rs"));
}
