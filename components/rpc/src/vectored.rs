//! True zero-copy scatter-gather (`writev`) frame transmission.
//!
//! Encodes FlatBuffers metadata headers into a reusable small `BytesMut` and
//! submits alternating `[IoSlice(header), IoSlice(bulk_payload), ...]` directly
//! to `AsyncWrite::write_vectored`, eliminating the `memcpy` of bulk payload
//! bytes that `tokio_util::codec::FramedWrite` performs when flattening frames
//! into a single contiguous staging buffer.

use std::io::{self, IoSlice};

use bytes::BytesMut;
use smallvec::SmallVec;
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::frame::Frame;

/// Maximum number of `IoSlice` segments submitted per `writev` syscall.
/// Linux `IOV_MAX` is 1024; 64 comfortably covers 32 payload-bearing frames
/// on the stack without heap allocation.
const MAX_IOV: usize = 64;

/// Write a slice of [`Frame`]s using scatter-gather `writev` without copying
/// bulk payload bytes.
///
/// `header_buf` is reused across calls to hold only the compact length-field +
/// FlatBuffers metadata prefixes.
pub async fn write_frames_vectored<W: AsyncWrite + Unpin>(
    writer: &mut W,
    header_buf: &mut BytesMut,
    frames: &[Frame],
) -> io::Result<()> {
    if frames.is_empty() {
        return Ok(());
    }

    header_buf.clear();

    // First pass: encode all metadata headers contiguously into `header_buf`,
    // recording `(header_start, header_end)` for each frame.
    let mut header_ranges: SmallVec<[(usize, usize); 32]> = SmallVec::with_capacity(frames.len());
    for frame in frames {
        let start = header_buf.len();
        frame
            .encode_header(header_buf)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        header_ranges.push((start, header_buf.len()));
    }

    // Second pass: assemble `IoSlice`s pointing directly into `header_buf` and
    // each frame's zero-copy `Bytes` payload, writing in `MAX_IOV` chunks.
    let header_bytes: &[u8] = header_buf.as_ref();
    let mut slices: SmallVec<[IoSlice<'_>; MAX_IOV]> = SmallVec::new();

    for (frame, &(h_start, h_end)) in frames.iter().zip(header_ranges.iter()) {
        let bulk = frame.payload.as_deref().unwrap_or(&[]);
        let needed = if bulk.is_empty() { 1 } else { 2 };
        if slices.len() + needed > MAX_IOV {
            write_all_vectored(writer, &mut slices).await?;
            slices.clear();
        }
        slices.push(IoSlice::new(&header_bytes[h_start..h_end]));
        if !bulk.is_empty() {
            slices.push(IoSlice::new(bulk));
        }
    }

    if !slices.is_empty() {
        write_all_vectored(writer, &mut slices).await?;
    }

    Ok(())
}

/// Write all bytes across `slices` via `AsyncWriteExt::write_vectored`, handling
/// short writes cleanly.
async fn write_all_vectored<W: AsyncWrite + Unpin>(
    writer: &mut W,
    slices: &mut [IoSlice<'_>],
) -> io::Result<()> {
    let mut idx = 0usize;
    let mut offset = 0usize;

    while idx < slices.len() {
        // Build a view starting at the current slice with any partial-write offset applied.
        let mut window: SmallVec<[IoSlice<'_>; MAX_IOV]> = SmallVec::new();
        let first = &slices[idx][offset..];
        if !first.is_empty() {
            window.push(IoSlice::new(first));
        }
        for s in &slices[idx + 1..] {
            if !s.is_empty() {
                window.push(IoSlice::new(s));
            }
        }
        if window.is_empty() {
            break;
        }

        let n = writer.write_vectored(&window).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "write_vectored returned 0 bytes",
            ));
        }

        // Advance `(idx, offset)` by `n` bytes.
        let mut remaining = n;
        while idx < slices.len() && remaining > 0 {
            let avail = slices[idx].len() - offset;
            if remaining < avail {
                offset += remaining;
                remaining = 0;
            } else {
                remaining -= avail;
                idx += 1;
                offset = 0;
            }
        }
    }

    Ok(())
}
