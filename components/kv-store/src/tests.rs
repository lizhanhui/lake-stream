use bytes::{Bytes, BytesMut};

use crate::chunk::{
    CHUNK_SIZE, DEFAULT_INLINE_THRESHOLD, PayloadRef, delete_chunked_payload, load_chunked_payload,
    put_chunked_payload,
};
use crate::memory::MemoryKvStore;
use crate::{KvStore, KvWriteOp, prefix_end_key};

#[test]
fn prefix_end_key_edge_cases() {
    assert_eq!(prefix_end_key(b""), None);
    assert_eq!(prefix_end_key(&[0xFF, 0xFF]), None);
    assert_eq!(prefix_end_key(b"abc"), Some(b"abd".to_vec()));
    assert_eq!(prefix_end_key(&[0x01, 0xFF]), Some(vec![0x02]));
}

#[tokio::test]
async fn memory_kv_basic_crud_and_scans() {
    let kv = MemoryKvStore::new();
    kv.write_batch(vec![
        KvWriteOp::Put {
            key: b"ret/norm/sensors/a/temp".to_vec(),
            value: Bytes::from_static(b"21"),
        },
        KvWriteOp::Put {
            key: b"ret/norm/sensors/b/temp".to_vec(),
            value: Bytes::from_static(b"22"),
        },
        KvWriteOp::Put {
            key: b"ret/dollar/$SYS/uptime".to_vec(),
            value: Bytes::from_static(b"999"),
        },
    ])
    .await
    .unwrap();

    assert_eq!(
        kv.get(b"ret/norm/sensors/a/temp").await.unwrap(),
        Some(Bytes::from_static(b"21"))
    );

    let norm = kv.scan_prefix(b"ret/norm/sensors/", 10).await.unwrap();
    assert_eq!(norm.len(), 2);
    assert_eq!(norm[0].0.as_ref(), b"ret/norm/sensors/a/temp");
    assert_eq!(norm[1].0.as_ref(), b"ret/norm/sensors/b/temp");

    let batched = kv
        .batch_get(&[
            b"ret/norm/sensors/b/temp".to_vec(),
            b"ret/norm/missing".to_vec(),
        ])
        .await
        .unwrap();
    assert_eq!(batched.len(), 1);
    assert_eq!(batched[0].1.as_ref(), b"22");

    kv.delete(b"ret/norm/sensors/a/temp").await.unwrap();
    assert_eq!(kv.get(b"ret/norm/sensors/a/temp").await.unwrap(), None);
}

#[tokio::test]
async fn memory_kv_mvcc_txn_read_your_own_writes_and_conflict() {
    let kv = MemoryKvStore::new();
    kv.put(b"sess/lease/c1".to_vec(), Bytes::from_static(b"epoch1"))
        .await
        .unwrap();

    let mut txn1 = kv.begin_txn().await.unwrap();
    let mut txn2 = kv.begin_txn().await.unwrap();

    assert_eq!(
        txn1.get(b"sess/lease/c1").await.unwrap(),
        Some(Bytes::from_static(b"epoch1"))
    );
    txn1.put(b"sess/lease/c1".to_vec(), Bytes::from_static(b"epoch2"))
        .await
        .unwrap();
    // Read-your-own-writes inside txn1
    assert_eq!(
        txn1.get(b"sess/lease/c1").await.unwrap(),
        Some(Bytes::from_static(b"epoch2"))
    );

    assert_eq!(
        txn2.get(b"sess/lease/c1").await.unwrap(),
        Some(Bytes::from_static(b"epoch1"))
    );
    txn2.put(b"sess/lease/c1".to_vec(), Bytes::from_static(b"epoch2-b"))
        .await
        .unwrap();

    // First committer wins; second gets Conflict
    txn1.commit().await.unwrap();
    let err = txn2.commit().await.unwrap_err();
    assert!(err.is_conflict(), "expected Conflict, got {err:?}");
    assert_eq!(
        kv.get(b"sess/lease/c1").await.unwrap(),
        Some(Bytes::from_static(b"epoch2"))
    );
}

#[tokio::test]
async fn chunked_payload_inline_and_multi_chunk_round_trip() {
    let kv = MemoryKvStore::new();
    let prefix = b"c/ret/chunk/";

    // Inline payload (<= 64 KiB)
    let small = Bytes::from(vec![0xAB; DEFAULT_INLINE_THRESHOLD]);
    let small_ref = put_chunked_payload(&kv, prefix, small.clone())
        .await
        .unwrap();
    assert!(matches!(small_ref, PayloadRef::Inline(_)));
    let mut enc = BytesMut::new();
    small_ref.encode(&mut enc);
    let mut slice = enc.as_ref();
    let decoded_small = PayloadRef::decode(&mut slice).unwrap();
    assert!(slice.is_empty());
    assert_eq!(
        load_chunked_payload(&kv, prefix, &decoded_small)
            .await
            .unwrap(),
        small
    );

    // Multi-chunk payload (3.5 chunks = 224 KiB)
    let large_len = CHUNK_SIZE * 3 + CHUNK_SIZE / 2;
    let large: Bytes = (0..large_len).map(|i| (i % 251) as u8).collect();
    let large_ref = put_chunked_payload(&kv, prefix, large.clone())
        .await
        .unwrap();
    match &large_ref {
        PayloadRef::Chunked {
            total_len,
            chunk_count,
            ..
        } => {
            assert_eq!(*total_len as usize, large_len);
            assert_eq!(*chunk_count, 4);
        }
        other => panic!("expected Chunked, got {other:?}"),
    }

    let mut enc = BytesMut::new();
    large_ref.encode(&mut enc);
    let mut slice = enc.as_ref();
    let decoded_large = PayloadRef::decode(&mut slice).unwrap();
    assert!(slice.is_empty());
    assert_eq!(
        load_chunked_payload(&kv, prefix, &decoded_large)
            .await
            .unwrap(),
        large
    );

    // Deleting chunks removes all chunk keys
    delete_chunked_payload(&kv, prefix, &decoded_large)
        .await
        .unwrap();
    let remaining = kv.scan_prefix(prefix, 100).await.unwrap();
    assert!(remaining.is_empty());
}
