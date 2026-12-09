use super::*;
use crate::extent::{Extent, ExtentWriter};
use common::types::{Epoch, ExtentId, Offset};

fn sealed_extent(payloads: &[&[u8]]) -> Extent {
    let mut extent = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 2 * 1024 * 1024, Epoch(0));
    for payload in payloads {
        extent
            .append(Bytes::copy_from_slice(payload))
            .expect("append should succeed");
    }
    extent.seal(None);
    extent.reader()
}

fn sealed_extent_at(start_offset: u64, payloads: &[&[u8]]) -> Extent {
    let mut extent =
        ExtentWriter::with_capacity(ExtentId(1), Offset(start_offset), 2 * 1024 * 1024, Epoch(0));
    for payload in payloads {
        extent
            .append(Bytes::copy_from_slice(payload))
            .expect("append should succeed");
    }
    extent.seal(None);
    extent.reader()
}

fn decode_all_blocks(
    encoded: &[u8],
) -> (
    S3ExtentFooter,
    Vec<OffsetIndexEntry>,
    Vec<u64>,
    Vec<CachedRecord>,
) {
    let footer = S3ExtentFooter::decode(encoded).expect("decode footer");
    assert_eq!(footer.file_size as usize, encoded.len());
    if footer.block_count == 0 {
        return (footer, Vec::new(), Vec::new(), Vec::new());
    }
    let off_start = footer.offset_index_handle.offset as usize;
    let off_end = footer.offset_index_handle.end_offset().unwrap() as usize;
    let offset_index = decode_offset_index(&footer, &encoded[off_start..off_end]).unwrap();

    let ts_start = footer.time_index_handle.offset as usize;
    let ts_end = footer.time_index_handle.end_offset().unwrap() as usize;
    let time_index = decode_time_index(&footer, &encoded[ts_start..ts_end]).unwrap();

    let mut all_records = Vec::new();
    for b in 0..footer.block_count {
        let (bs, be) = data_block_byte_range(&footer, &offset_index, b).unwrap();
        let recs = decode_data_block_records(
            &encoded[bs as usize..be as usize],
            DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES,
            offset_index[b as usize].rel_offset,
        )
        .unwrap();
        all_records.extend(recs);
    }
    (footer, offset_index, time_index, all_records)
}

// ── Footer tests ────────────────────────────────────────────────────────

#[test]
fn footer_encode_decode_round_trip() {
    let mut footer = S3ExtentFooter {
        stream_id: 42,
        start_offset: 1000,
        end_offset: 2000,
        first_timestamp_ms: 1_764_580_000_000,
        max_timestamp_ms: 1_764_580_060_000,
        file_size: 50000 + 200 + 133 + S3_EXTENT_FOOTER_SIZE as u64,
        data_size: 50000,
        offset_span: 1000,
        entry_count: 100,
        block_count: 16,
        target_block_size: DEFAULT_S3_DATA_BLOCK_BYTES as u32,
        offset_index_handle: BlockHandle::new(50000, 200),
        time_index_handle: BlockHandle::new(50200, 133),
        meta_block_handle: BlockHandle::default(),
        default_compression: Compression::Zstd,
        checksum_type: S3_CHECKSUM_CRC32,
        flags: 0,
        version: S3_EXTENT_VERSION,
        footer_crc32: 0,
        magic: S3_EXTENT_FOOTER_MAGIC,
    };
    footer.footer_crc32 = footer.compute_crc32();

    let encoded = footer.encode();
    assert_eq!(encoded.len(), S3_EXTENT_FOOTER_SIZE);

    let decoded = S3ExtentFooter::decode(&encoded).unwrap();
    assert_eq!(footer, decoded);
}

#[test]
fn footer_rejects_bad_magic_version_crc_and_short_buf() {
    let extent = sealed_extent(&[b"abc"]);
    let encoded = encode_extent(StreamId(1), &extent, Compression::None);

    // Short buffer
    assert!(matches!(
        S3ExtentFooter::decode(&encoded[..64]),
        Err(CodecError::FooterTooShort { .. })
    ));

    // Bad magic
    let mut bad_magic = encoded.clone();
    let last = bad_magic.len() - 1;
    bad_magic[last] ^= 0xFF;
    assert!(matches!(
        S3ExtentFooter::decode(&bad_magic),
        Err(CodecError::BadMagic { .. })
    ));

    // Bad version (bytes 114..116 of footer)
    let mut bad_ver = encoded.clone();
    let f_base = bad_ver.len() - S3_EXTENT_FOOTER_SIZE;
    bad_ver[f_base + 114..f_base + 116].copy_from_slice(&3u16.to_be_bytes());
    assert!(matches!(
        S3ExtentFooter::decode(&bad_ver),
        Err(CodecError::UnsupportedVersion { version: 3, .. })
    ));

    // Corrupted footer body byte -> CRC32 mismatch
    let mut bad_crc = encoded.clone();
    bad_crc[f_base] ^= 0x01;
    let err = S3ExtentFooter::decode(&bad_crc).unwrap_err();
    assert!(err.to_string().contains("footer CRC32 mismatch"), "{err}");
}

#[test]
fn s3_key_format() {
    let key = s3_key("default", StreamId(42), 1000, 2000);
    assert_eq!(key, "default/data/42/1000_2000.dat");
}

// ── Encode / Decode tests ───────────────────────────────────────────────

#[test]
fn encode_empty_extent_is_exact_128b_footer() {
    let extent = sealed_extent(&[]);
    let encoded = encode_extent(StreamId(1), &extent, Compression::None);

    assert_eq!(encoded.len(), S3_EXTENT_FOOTER_SIZE);
    let footer = S3ExtentFooter::decode(&encoded).unwrap();
    assert_eq!(footer.offset_span, 0);
    assert_eq!(footer.entry_count, 0);
    assert_eq!(footer.block_count, 0);
    assert_eq!(footer.data_size, 0);
    assert_eq!(footer.file_size, S3_EXTENT_FOOTER_SIZE as u64);
    assert_eq!(footer.start_offset, 0);
    assert_eq!(footer.end_offset, 0);
}

#[test]
fn encode_small_extent_single_block() {
    let extent = sealed_extent(&[b"aaa", b"bbb", b"ccc"]);
    let encoded = encode_extent(StreamId(5), &extent, Compression::None);

    let (footer, offset_idx, time_idx, recs) = decode_all_blocks(&encoded);
    assert_eq!(footer.stream_id, 5);
    assert_eq!(footer.offset_span, 3);
    assert_eq!(footer.entry_count, 3);
    assert_eq!(footer.block_count, 1);
    assert_eq!(footer.start_offset, 0);
    assert_eq!(footer.end_offset, 3);
    // 3 * (16 + 3) = 57 bytes raw + 5 byte block trailer = 62 bytes data section
    assert_eq!(footer.data_size, 62);
    assert_eq!(
        offset_idx,
        vec![OffsetIndexEntry {
            rel_offset: 0,
            block_offset: 0
        }]
    );
    assert_eq!(time_idx.len(), 1);
    assert_eq!(recs.len(), 3);
    assert_eq!(recs[0].payload.as_ref(), b"aaa");
    assert_eq!(recs[2].payload.as_ref(), b"ccc");
}

#[test]
fn encode_multi_block_all_compressions_and_sparse_indices() {
    // 300 records x ~60B each (~18 KiB) with 4 KiB target block size -> 5 blocks.
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(100), 1024 * 1024, Epoch(0));
    for i in 0..300u64 {
        let payload = format!("record-{i:04}-compressible-payload-data-for-sst-block");
        ext.append_entry(Bytes::from(payload), 1, 10_000 + i * 10)
            .unwrap();
    }
    ext.seal(None);

    let raw_encoded = ExtentFlushSnapshot::from_extent(StreamId(10), &ext, 400)
        .encode_with_block_size(Compression::None, 4096);
    let raw_footer = S3ExtentFooter::decode(&raw_encoded).unwrap();
    assert!(
        raw_footer.block_count >= 4,
        "expected >=4 blocks, got {}",
        raw_footer.block_count
    );

    for comp in [Compression::None, Compression::Zstd, Compression::Lz4] {
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(10), &ext, 400)
            .encode_with_block_size(comp, 4096);
        let (footer, offset_idx, time_idx, recs) = decode_all_blocks(&encoded);

        assert_eq!(footer.version, S3_EXTENT_VERSION);
        assert_eq!(footer.start_offset, 100);
        assert_eq!(footer.end_offset, 400);
        assert_eq!(footer.offset_span, 300);
        assert_eq!(footer.entry_count, 300);
        assert_eq!(footer.first_timestamp_ms, 10_000);
        assert_eq!(footer.max_timestamp_ms, 10_000 + 299 * 10);
        assert_eq!(footer.default_compression, comp);
        assert_eq!(offset_idx.len(), footer.block_count as usize);
        assert_eq!(time_idx.len(), footer.block_count as usize);
        assert_eq!(recs.len(), 300);

        if comp != Compression::None {
            assert!(
                footer.data_size < raw_footer.data_size,
                "{comp:?} should shrink data_size: {} vs {}",
                footer.data_size,
                raw_footer.data_size
            );
        }

        for b in 0..footer.block_count as usize {
            let seq_start = offset_idx[b].rel_offset as usize;
            let seq_end = if b + 1 < offset_idx.len() {
                offset_idx[b + 1].rel_offset as usize
            } else {
                footer.offset_span as usize
            };
            assert_eq!(time_idx[b], 10_000 + (seq_end - 1) as u64 * 10);
            assert_eq!(recs[seq_start].timestamp_ms, 10_000 + seq_start as u64 * 10);
        }
    }
}

#[test]
fn incompressible_block_auto_bypasses_to_none_trailer() {
    // Pseudo-random incompressible bytes (LCG).
    let mut state = 0x1234_5678_9ABC_DEF0u64;
    let mut noise = vec![0u8; 4096];
    for b in &mut noise {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *b = (state >> 56) as u8;
    }

    let extent = sealed_extent(&[&noise]);
    for comp in [Compression::Zstd, Compression::Lz4] {
        let encoded = encode_extent(StreamId(7), &extent, comp);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        let offset_idx = decode_offset_index(
            &footer,
            &encoded[footer.offset_index_handle.offset as usize
                ..footer.offset_index_handle.end_offset().unwrap() as usize],
        )
        .unwrap();
        let (bs, be) = data_block_byte_range(&footer, &offset_idx, 0).unwrap();
        let stored = &encoded[bs as usize..be as usize];
        let trailer_comp = stored[stored.len() - BLOCK_TRAILER_SIZE];
        assert_eq!(
            trailer_comp,
            Compression::None as u8,
            "incompressible block under {comp:?} must store Compression::None in trailer"
        );
        let recs =
            decode_data_block_records(stored, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, 0).unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].payload.as_ref(), noise.as_slice());
    }
}

#[test]
fn oversized_single_record_forms_dedicated_block() {
    // A 512 KiB record exceeds DEFAULT_S3_DATA_BLOCK_BYTES (128 KiB) -> dedicated 1-record block.
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 2 * 1024 * 1024, Epoch(0));
    ext.append(Bytes::from_static(b"small-before")).unwrap();
    ext.append(Bytes::from(vec![0xABu8; 512 * 1024])).unwrap();
    ext.append(Bytes::from_static(b"small-after")).unwrap();
    ext.seal(None);

    let encoded = encode_extent(StreamId(9), &ext, Compression::Lz4);
    let (footer, offset_idx, _, recs) = decode_all_blocks(&encoded);
    assert_eq!(footer.block_count, 3);
    assert_eq!(offset_idx[0].rel_offset, 0);
    assert_eq!(offset_idx[1].rel_offset, 1);
    assert_eq!(offset_idx[2].rel_offset, 2);
    assert_eq!(recs.len(), 3);
    assert_eq!(recs[0].payload.as_ref(), b"small-before");
    assert_eq!(recs[1].payload.len(), 512 * 1024);
    assert_eq!(recs[2].payload.as_ref(), b"small-after");
}

#[test]
fn encode_extent_range_trim_and_partial() {
    let extent = sealed_extent_at(100, &[b"a", b"b", b"c", b"d", b"e"]);

    // Trim excess local records
    let (enc_trim, actual_trim) = encode_extent_range(StreamId(1), &extent, Compression::None, 103);
    assert_eq!(actual_trim, 103);
    let (f_trim, _, _, recs_trim) = decode_all_blocks(&enc_trim);
    assert_eq!(f_trim.offset_span, 3);
    assert_eq!(f_trim.entry_count, 3);
    assert_eq!(f_trim.end_offset, 103);
    assert_eq!(recs_trim.len(), 3);

    // Partial local records (< requested end_offset)
    let (enc_part, actual_part) = encode_extent_range(StreamId(1), &extent, Compression::None, 110);
    assert_eq!(actual_part, 105);
    let (f_part, _, _, recs_part) = decode_all_blocks(&enc_part);
    assert_eq!(f_part.offset_span, 5);
    assert_eq!(f_part.end_offset, 105);
    assert_eq!(recs_part.len(), 5);

    // Zero requested records
    let (enc_empty, actual_empty) =
        encode_extent_range(StreamId(1), &extent, Compression::None, 100);
    assert_eq!(actual_empty, 100);
    let f_empty = S3ExtentFooter::decode(&enc_empty).unwrap();
    assert_eq!(f_empty.offset_span, 0);
    assert_eq!(enc_empty.len(), S3_EXTENT_FOOTER_SIZE);
}

#[test]
fn recycled_extent_stale_index_does_not_truncate_or_panic_s3_flush() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    for i in 0..20u32 {
        ext.append(Bytes::from(format!("g1-{i:07}"))).unwrap();
    }
    ext.seal(None);

    ext.reset(ExtentId(2), Offset(20), Epoch(0));
    for i in 0..5u32 {
        ext.append(Bytes::from(vec![b'A' + i as u8; 200])).unwrap();
    }
    ext.seal(None);
    let snap2 = ExtentFlushSnapshot::from_extent(StreamId(1), &ext, 25);
    assert_eq!(snap2.offset_span, 5);
    let enc2 = snap2.encode(Compression::None);
    let (_, _, _, recs2) = decode_all_blocks(&enc2);
    assert_eq!(recs2.len(), 5);
    for (i, rec) in recs2.iter().enumerate() {
        assert_eq!(rec.payload.as_ref(), vec![b'A' + i as u8; 200].as_slice());
    }

    ext.reset(ExtentId(3), Offset(25), Epoch(0));
    for i in 0..3u32 {
        ext.append(Bytes::from(format!("t{i:03}"))).unwrap();
    }
    ext.seal(None);
    let snap3 = ExtentFlushSnapshot::from_extent(StreamId(1), &ext, 28);
    let enc3 = snap3.encode(Compression::Lz4);
    let (_, _, _, recs3) = decode_all_blocks(&enc3);
    assert_eq!(recs3.len(), 3);
    assert_eq!(recs3[0].payload.as_ref(), b"t000");
    assert_eq!(recs3[2].payload.as_ref(), b"t002");
}

#[test]
fn compression_config_and_tag_round_trip() {
    assert_eq!(Compression::from_config("none").unwrap(), Compression::None);
    assert_eq!(Compression::from_config("").unwrap(), Compression::None);
    assert_eq!(Compression::from_config("zstd").unwrap(), Compression::Zstd);
    assert_eq!(Compression::from_config("ZSTD").unwrap(), Compression::Zstd);
    assert_eq!(Compression::from_config("lz4").unwrap(), Compression::Lz4);
    assert_eq!(Compression::from_config("LZ4").unwrap(), Compression::Lz4);
    assert!(Compression::from_config("brotli").is_err());

    for val in 0..=2u8 {
        assert_eq!(Compression::from_u8(val).unwrap() as u8, val);
    }
    assert!(Compression::from_u8(3).is_err());
}

// ── T-1: Footer layout validation ───────────────────────────────────────

#[test]
fn footer_validate_layout_rejects_invalid_and_overlapping_sections() {
    let base_valid = || S3ExtentFooter {
        stream_id: 1,
        start_offset: 100,
        end_offset: 200,
        first_timestamp_ms: 1000,
        max_timestamp_ms: 2000,
        file_size: 1000 + 50 + 40 + S3_EXTENT_FOOTER_SIZE as u64,
        data_size: 1000,
        offset_span: 100,
        entry_count: 100,
        block_count: 4,
        target_block_size: DEFAULT_S3_DATA_BLOCK_BYTES as u32,
        offset_index_handle: BlockHandle::new(1000, 50),
        time_index_handle: BlockHandle::new(1050, 40),
        meta_block_handle: BlockHandle::default(),
        default_compression: Compression::None,
        checksum_type: S3_CHECKSUM_CRC32,
        flags: 0,
        version: S3_EXTENT_VERSION,
        footer_crc32: 0,
        magic: S3_EXTENT_FOOTER_MAGIC,
    };
    assert!(S3ExtentFooter::decode(&base_valid().encode()).is_ok());

    // 1. start + record_count != end_offset
    let mut f = base_valid();
    f.end_offset = 201;
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));

    // 2. Inverted min/max timestamps
    let mut f = base_valid();
    f.first_timestamp_ms = 3000;
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));

    // 3. Empty extent with meta_block_handle != default (ISSUE-6)
    let mut f = S3ExtentFooter {
        stream_id: 1,
        start_offset: 0,
        end_offset: 0,
        first_timestamp_ms: 0,
        max_timestamp_ms: 0,
        file_size: 10 + S3_EXTENT_FOOTER_SIZE as u64,
        data_size: 0,
        offset_span: 0,
        entry_count: 0,
        block_count: 0,
        target_block_size: DEFAULT_S3_DATA_BLOCK_BYTES as u32,
        offset_index_handle: BlockHandle::default(),
        time_index_handle: BlockHandle::default(),
        meta_block_handle: BlockHandle::new(0, 10),
        default_compression: Compression::None,
        checksum_type: S3_CHECKSUM_CRC32,
        flags: 0,
        version: S3_EXTENT_VERSION,
        footer_crc32: 0,
        magic: S3_EXTENT_FOOTER_MAGIC,
    };
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));
    // Empty extent with non-zero data_size
    f.meta_block_handle = BlockHandle::default();
    f.data_size = 10;
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));

    // 4. Non-empty with block_count == 0 or block_count > record_count
    let mut f = base_valid();
    f.block_count = 0;
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));
    let mut f = base_valid();
    f.block_count = 101;
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));

    // 5. Overlapping offset_index and time_index handles
    let mut f = base_valid();
    f.time_index_handle = BlockHandle::new(1040, 50);
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));

    // 6. Gap between data_size and offset_index_handle
    let mut f = base_valid();
    f.offset_index_handle = BlockHandle::new(1010, 50);
    f.time_index_handle = BlockHandle::new(1060, 40);
    f.file_size = 1100 + S3_EXTENT_FOOTER_SIZE as u64;
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));

    // 7. file_size mismatch
    let mut f = base_valid();
    f.file_size += 1;
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));

    // 8. Unsupported checksum_type
    let mut f = base_valid();
    f.checksum_type = 99;
    assert!(matches!(
        S3ExtentFooter::decode(&f.encode()),
        Err(CodecError::CorruptData { .. })
    ));
}

// ── T-2: Corrupt offset/time index rejection ────────────────────────────

#[test]
fn decode_offset_and_time_indices_reject_corrupt_entries() {
    let footer = S3ExtentFooter {
        stream_id: 1,
        start_offset: 0,
        end_offset: 20,
        first_timestamp_ms: 100,
        max_timestamp_ms: 500,
        file_size: 200 + 29 + 21 + S3_EXTENT_FOOTER_SIZE as u64,
        data_size: 200,
        offset_span: 20,
        entry_count: 20,
        block_count: 2,
        target_block_size: 100,
        offset_index_handle: BlockHandle::new(200, 29),
        time_index_handle: BlockHandle::new(229, 21),
        meta_block_handle: BlockHandle::default(),
        default_compression: Compression::None,
        checksum_type: S3_CHECKSUM_CRC32,
        flags: 0,
        version: S3_EXTENT_VERSION,
        footer_crc32: 0,
        magic: S3_EXTENT_FOOTER_MAGIC,
    };

    let wrap = |raw: &[u8]| {
        let mut out = Vec::new();
        encode_block_into(&mut out, raw, Compression::None);
        out
    };

    let encode_off = |entries: &[(u32, u64)]| {
        let mut raw = Vec::new();
        for &(r, b) in entries {
            raw.extend_from_slice(&r.to_be_bytes());
            raw.extend_from_slice(&b.to_be_bytes());
        }
        wrap(&raw)
    };
    let encode_ts = |entries: &[u64]| {
        let mut raw = Vec::new();
        for &t in entries {
            raw.extend_from_slice(&t.to_be_bytes());
        }
        wrap(&raw)
    };

    // Valid baseline
    assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (10, 100)])).is_ok());
    assert!(decode_time_index(&footer, &encode_ts(&[200, 500])).is_ok());

    // Non-zero first entry
    assert!(decode_offset_index(&footer, &encode_off(&[(1, 0), (10, 100)])).is_err());
    assert!(decode_offset_index(&footer, &encode_off(&[(0, 5), (10, 100)])).is_err());
    // Non-monotonic rel_offset / rel_offset >= record_count
    assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (0, 100)])).is_err());
    assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (20, 100)])).is_err());
    // block_offset too close (< BLOCK_TRAILER_SIZE) or >= data_size
    assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (10, 4)])).is_err());
    assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (10, 200)])).is_err());
    // Raw size mismatch (only 1 entry when block_count == 2)
    assert!(decode_offset_index(&footer, &encode_off(&[(0, 0)])).is_err());

    // Time index: out-of-order per-block maxes are valid (CreateTime),
    // while any entry exceeding footer.max_timestamp_ms or raw size mismatch is rejected.
    assert!(decode_time_index(&footer, &encode_ts(&[300, 200])).is_ok());
    assert!(decode_time_index(&footer, &encode_ts(&[501, 200])).is_err());
    assert!(decode_time_index(&footer, &encode_ts(&[300, 501])).is_err());
    assert!(decode_time_index(&footer, &encode_ts(&[300])).is_err());
}

// ── T-3: Compressed sparse index blocks (Zstd & Lz4) ────────────────────

#[test]
fn compressed_index_blocks_round_trip_zstd_and_lz4() {
    // 40 blocks -> OffsetIndex = 480 B >= 256 B, TimeIndex = 320 B >= 256 B.
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 2 * 1024 * 1024, Epoch(0));
    for i in 0..400u64 {
        ext.append_entry(
            Bytes::from(format!("compressed-idx-rec-{i:04}-payload-padding")),
            1,
            1_764_580_000_000 + i,
        )
        .unwrap();
    }
    ext.seal(None);

    for comp in [Compression::Zstd, Compression::Lz4] {
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(33), &ext, 400)
            .encode_with_block_size(comp, 512);
        let (footer, offset_idx, time_idx, recs) = decode_all_blocks(&encoded);
        assert!(
            footer.block_count >= 35,
            "expected >=35 blocks to trigger index compression, got {}",
            footer.block_count
        );
        // Verify both sparse index blocks actually compressed under Zstd/Lz4.
        let off_end = footer.offset_index_handle.end_offset().unwrap() as usize;
        let off_trailer_comp = encoded[off_end - BLOCK_TRAILER_SIZE];
        let ts_end = footer.time_index_handle.end_offset().unwrap() as usize;
        let ts_trailer_comp = encoded[ts_end - BLOCK_TRAILER_SIZE];
        assert_eq!(
            off_trailer_comp, comp as u8,
            "OffsetIndexBlock should be compressed with {comp:?}"
        );
        assert_eq!(
            ts_trailer_comp, comp as u8,
            "TimeIndexBlock should be compressed with {comp:?}"
        );
        assert_eq!(offset_idx.len(), footer.block_count as usize);
        assert_eq!(time_idx.len(), footer.block_count as usize);
        assert_eq!(recs.len(), 400);
    }
}

// ── T-13: 256 MiB worst-case tiny-record sparse index fits in 64 KiB ────

#[test]
fn worst_case_256mib_tiny_records_index_fits_in_64kib_suffix() {
    // 256 MiB / 128 KiB = 2,048 Data Blocks (worst case for 20 B MQTT payloads).
    let block_count = (256 * 1024 * 1024) / DEFAULT_S3_DATA_BLOCK_BYTES;
    assert_eq!(block_count, 2048);

    let mut raw_offset = Vec::with_capacity(block_count * OFFSET_INDEX_ENTRY_SIZE);
    let mut raw_time = Vec::with_capacity(block_count * TIME_INDEX_ENTRY_SIZE);
    for b in 0..block_count {
        let rel_off = (b * 4096) as u32;
        let byte_off = (b * DEFAULT_S3_DATA_BLOCK_BYTES) as u64;
        let max_ts = 1_764_580_000_000u64 + (b as u64) * 5;
        raw_offset.extend_from_slice(&rel_off.to_be_bytes());
        raw_offset.extend_from_slice(&byte_off.to_be_bytes());
        raw_time.extend_from_slice(&max_ts.to_be_bytes());
    }

    for comp in [Compression::None, Compression::Lz4, Compression::Zstd] {
        let mut tail = Vec::new();
        let off_sz = encode_block_into(&mut tail, &raw_offset, comp) as usize;
        let ts_sz = encode_block_into(&mut tail, &raw_time, comp) as usize;
        let total_meta_bytes = off_sz + ts_sz + S3_EXTENT_FOOTER_SIZE;
        assert!(
            total_meta_bytes <= 64 * 1024,
            "256 MiB worst-case footer+indices under {comp:?} ({total_meta_bytes} B) must fit in 64 KiB suffix"
        );
    }
}

// ── T-15 (ISSUE-3): Seal limit < committed_count & truncated snapshot ───

#[test]
fn encode_with_seal_limit_below_committed_count_does_not_panic() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(50), 64 * 1024, Epoch(0));
    for i in 0..10u64 {
        ext.append_entry(Bytes::from(format!("rec-{i}")), 1, 1_000 + i * 10)
            .unwrap();
    }
    ext.seal(None);
    ext.correct_seal_offset(54);
    assert_eq!(ext.offset_span(), 10);
    assert_eq!(ext.readable_offset_span(), 4);

    let (encoded, actual_end) = encode_extent_range(StreamId(7), &ext, Compression::Zstd, 60);
    assert_eq!(actual_end, 54);
    let (footer, _, _, recs) = decode_all_blocks(&encoded);
    assert_eq!(footer.offset_span, 4);
    assert_eq!(footer.entry_count, 4);
    assert_eq!(footer.end_offset, 54);
    assert_eq!(recs.len(), 4);
    assert_eq!(recs[3].payload.as_ref(), b"rec-3");

    let mut snap = ExtentFlushSnapshot::from_extent(StreamId(7), &ext, 54);
    snap.offset_span = 99;
    let defensive = snap.encode(Compression::Lz4);
    let (f_def, _, _, recs_def) = decode_all_blocks(&defensive);
    assert_eq!(f_def.offset_span, 4);
    assert_eq!(f_def.end_offset, 54);
    assert_eq!(recs_def.len(), 4);
}

// ── ISSUE-4: Exact block offset_span verification ───────────────────────

#[test]
fn decode_data_block_records_exact_rejects_count_mismatch() {
    let ext = sealed_extent(&[b"one", b"two", b"three"]);
    let encoded = encode_extent(StreamId(1), &ext, Compression::Zstd);
    let footer = S3ExtentFooter::decode(&encoded).unwrap();
    let off_s = footer.offset_index_handle.offset as usize;
    let off_e = footer.offset_index_handle.end_offset().unwrap() as usize;
    let off_idx = decode_offset_index(&footer, &encoded[off_s..off_e]).unwrap();
    let (bs, be) = data_block_byte_range(&footer, &off_idx, 0).unwrap();
    let stored = &encoded[bs as usize..be as usize];

    assert_eq!(
        data_block_offset_span(&footer, &off_idx, 0).unwrap(),
        (0, 3)
    );
    assert!(
        decode_data_block_records_exact(stored, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, 0, 3).is_ok()
    );
    let err = decode_data_block_records_exact(stored, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, 0, 4)
        .unwrap_err();
    assert!(err.to_string().contains("offset_span mismatch"), "{err}");
}

/// CRB-004 regression: `ExtentFlushSnapshot::from_extent` floor-aligns an `end_offset` straddling a multi-offset entry.
#[test]
fn snapshot_floor_aligns_straddling_end_offset() {
    // Multi-offset extent: Entry 0 [0..10) ts=1000, Entry 1 [10..20) ts=5000.
    let mut ext = ExtentWriter::with_capacity(ExtentId(20), Offset(0), 4096, Epoch(1));
    ext.append_entry(Bytes::from_static(b"batch-a"), 10, 1000)
        .unwrap();
    ext.append_entry(Bytes::from_static(b"batch-b"), 10, 5000)
        .unwrap();
    ext.seal(None);

    // Straddling end_offset = 15 must floor-align to complete entry boundary 10 so
    // snapshot.actual_end_offset, snapshot.offset_span, and footer.end_offset agree.
    let snap = ExtentFlushSnapshot::from_extent(StreamId(7), &ext, 15);
    assert_eq!(snap.actual_end_offset, 10);
    assert_eq!(snap.offset_span, 10);
    assert_eq!(
        (snap.first_timestamp_ms, snap.max_timestamp_ms),
        (1000, 1000)
    );
    let encoded = snap.encode(Compression::None);
    let footer = S3ExtentFooter::decode(&encoded).unwrap();
    assert_eq!(footer.end_offset, 10);
    assert_eq!(footer.offset_span, 10);
    assert_eq!(footer.entry_count, 1);

    // Straddling Entry 0 (end_offset = 5) produces an empty snapshot (0..0).
    let empty_snap = ExtentFlushSnapshot::from_extent(StreamId(7), &ext, 5);
    assert_eq!(empty_snap.actual_end_offset, 0);
    assert_eq!(empty_snap.offset_span, 0);
    assert_eq!(
        (empty_snap.first_timestamp_ms, empty_snap.max_timestamp_ms),
        (0, 0)
    );
}

#[test]
fn meta_block_producer_state_round_trip_and_crc_validation() {
    use common::types::EntrySequence;

    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 64 * 1024, Epoch(1));
    ext.append_entry(Bytes::from_static(b"rec-0"), 3, 1000)
        .unwrap();
    ext.append_entry(Bytes::from_static(b"rec-1"), 2, 2000)
        .unwrap();
    ext.seal(None);

    let mut tbl = crate::producer_state::ProducerStateTable::new();
    tbl.record_committed(
        EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 0,
        },
        0,
        3,
        1000,
        50,
        0,
    );
    tbl.record_committed(
        EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 3,
        },
        3,
        2,
        2000,
        51,
        0,
    );
    let ps_bytes = tbl.encode_snapshot(Some(5), 55, 0).unwrap();

    for comp in [Compression::None, Compression::Lz4, Compression::Zstd] {
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(9), &ext, 5)
            .with_producer_state(Some(ps_bytes.clone()))
            .encode(comp);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert!(footer.meta_block_handle.size > 0);
        let meta_start = footer.meta_block_handle.offset as usize;
        let meta_end = meta_start + footer.meta_block_handle.size as usize;
        let decoded_tbl = decode_producer_state_meta_block(&footer, &encoded[meta_start..meta_end])
            .unwrap()
            .expect("meta block must decode");
        assert_eq!(decoded_tbl, tbl);

        // Flipping a byte inside the meta block fails CRC validation cleanly.
        let mut corrupt = encoded[meta_start..meta_end].to_vec();
        corrupt[0] ^= 0xFF;
        assert!(decode_producer_state_meta_block(&footer, &corrupt).is_err());
    }
}
