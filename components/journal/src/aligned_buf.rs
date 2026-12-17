//! 4 KiB-aligned DMA buffers suitable for `O_DIRECT` and `io_uring` `register_buffers`.

use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;

use crate::format::BLOCK_SIZE;

/// A heap-allocated byte buffer aligned to `BLOCK_SIZE` (4096 bytes) for `O_DIRECT`
/// and `io_uring` fixed-buffer registration.
pub(crate) struct AlignedBuf {
    ptr: NonNull<u8>,
    len: usize,
    layout: Layout,
}

// SAFETY: `AlignedBuf` owns its heap allocation exclusively, identical to `Box<[u8]>`.
unsafe impl Send for AlignedBuf {}
unsafe impl Sync for AlignedBuf {}

impl AlignedBuf {
    /// Allocate a zeroed buffer of `len` bytes (must be non-zero and a multiple of 4096).
    pub(crate) fn new_zeroed(len: usize) -> Self {
        assert!(len > 0 && len.is_multiple_of(BLOCK_SIZE));
        let layout = Layout::from_size_align(len, BLOCK_SIZE).expect("valid 4 KiB aligned layout");
        // SAFETY: `layout` has non-zero size and power-of-two alignment.
        let raw = unsafe { alloc_zeroed(layout) };
        let Some(ptr) = NonNull::new(raw) else {
            handle_alloc_error(layout);
        };
        Self { ptr, len, layout }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn as_iovec(&self) -> libc::iovec {
        libc::iovec {
            iov_base: self.ptr.as_ptr().cast(),
            iov_len: self.len,
        }
    }
}

impl Deref for AlignedBuf {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        // SAFETY: `ptr` is valid for `len` initialized bytes for the lifetime of `self`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl DerefMut for AlignedBuf {
    #[inline]
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: `&mut self` guarantees exclusive access to `ptr[..len]`.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        // SAFETY: `ptr` was allocated with `self.layout` in `new_zeroed`.
        unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
    }
}
