#![allow(dead_code)]

use common::types::{ExtentState, StreamId};
use stream_manager::metadata::MetadataStore;

/// Metadata invariant helper (ISSUE4-001): every stream's extents ordered by
/// `extent_id` must have strictly disjoint, non-overlapping, monotonic offset ranges.
pub(crate) async fn assert_disjoint_monotonic_extents(meta: &MetadataStore, stream_id: StreamId) {
    let extents = meta.get_extents(stream_id).await.unwrap();
    let mut prev_end: Option<u64> = None;
    for ext in &extents {
        if ext.state != ExtentState::Mutable {
            assert!(
                ext.start_offset <= ext.end_offset,
                "extent {} has inverted range [{}, {}) in {extents:?}",
                ext.extent_id,
                ext.start_offset,
                ext.end_offset
            );
        }
        if let Some(pe) = prev_end {
            assert!(
                pe <= ext.start_offset,
                "overlapping/non-monotonic extent ranges for stream {stream_id}: \
                 previous end_offset {pe} > extent {} start_offset {} ({extents:?})",
                ext.extent_id,
                ext.start_offset
            );
        }
        prev_end = Some(ext.end_offset.max(ext.start_offset));
    }
}
