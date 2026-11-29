//! Identity hasher for u32-keyed concurrent maps.
//!
//! `StreamId` is a newtype over `u32` — sequential, non-adversarial, small-space.
//! SipHash (the default) spends ~15 ns per hash to defend against hash-flooding
//! DoS, which is irrelevant for internal data structures keyed by server-assigned
//! IDs.  The identity hasher uses the `u32` value directly as the hash,
//! eliminating all hashing overhead on the hot append path.

use std::hash::{BuildHasher, Hasher};

/// 64-bit Fibonacci hashing multiplier (2^64 / phi).
/// Mixes low integer bits into the top 7 bits in 1 CPU cycle so SwissTable
/// (`hashbrown` / `std::collections::HashMap`) `h2 = hash >> 57` SIMD control
/// bytes distribute uniformly instead of colliding at `h2 == 0` (#19).
const FIB_HASH_MULT: u64 = 0x9E37_79B9_7F4A_7C15;

/// A fast integer [`Hasher`] using a 1-cycle Fibonacci multiply mix.
///
/// Only valid for keys that write at most 8 bytes (e.g. `u32` or `u64`).
/// Using this with variable-length or multi-field keys would produce collisions.
#[derive(Default)]
pub struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        // For u32: 4 bytes, zero-extended then mixed.
        // For u64: 8 bytes, mixed.
        debug_assert!(
            bytes.len() <= 8,
            "IdentityHasher is only valid for ≤8-byte keys"
        );
        let mut buf = [0u8; 8];
        buf[..bytes.len()].copy_from_slice(bytes);
        self.0 = u64::from_ne_bytes(buf).wrapping_mul(FIB_HASH_MULT);
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.0 = (i as u64).wrapping_mul(FIB_HASH_MULT);
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i.wrapping_mul(FIB_HASH_MULT);
    }
}

/// [`BuildHasher`] that produces [`IdentityHasher`] instances.
///
/// Use with `papaya::HashMap<StreamId, V, IdentityBuildHasher>` to eliminate
/// hashing overhead for u32-keyed lookups on the hot path.
#[derive(Clone, Default)]
pub struct IdentityBuildHasher;

impl BuildHasher for IdentityBuildHasher {
    type Hasher = IdentityHasher;

    #[inline]
    fn build_hasher(&self) -> IdentityHasher {
        IdentityHasher(0)
    }
}
