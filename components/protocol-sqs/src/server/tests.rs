use super::*;

#[test]
fn audit_codes_do_not_depend_on_xml_status_or_enum_order() {
    assert_eq!(audit_code(Error::AccessDenied), 1001);
    assert_eq!(audit_code(Error::ServiceUnavailable), 1012);
    assert_eq!(audit_code(Error::RequestThrottled), 1013);
    assert_eq!(audit_code(Error::ReceiptHandleIsInvalid), 1023);
}

#[tokio::test]
async fn plaintext_requires_explicit_loopback_development_listener() {
    let local = "127.0.0.1:9324".parse().unwrap();
    let public = "0.0.0.0:9324".parse().unwrap();
    assert!(
        tls_acceptor(local, true, None, None)
            .await
            .unwrap()
            .is_none()
    );
    assert!(tls_acceptor(public, true, None, None).await.is_err());
    assert!(tls_acceptor(local, false, None, None).await.is_err());
    assert!(tls_acceptor(local, true, Some("cert"), None).await.is_err());
    assert!(
        tls_acceptor(local, false, Some("missing"), Some("missing"))
            .await
            .is_err()
    );
}

#[test]
fn reject_conflicting_framing_compression_and_expansion_before_reading() {
    let mut headers = HeaderMap::new();
    assert_eq!(content_length(&headers).unwrap(), 0);
    headers.insert(header::CONTENT_LENGTH, MAX_REQUEST.into());
    assert_eq!(content_length(&headers).unwrap(), MAX_REQUEST);
    headers.insert(header::CONTENT_LENGTH, (MAX_REQUEST + 1).into());
    assert!(content_length(&headers).is_err());
    headers.insert(header::CONTENT_LENGTH, 3.into());
    headers.append(header::CONTENT_LENGTH, 2.into());
    assert!(content_length(&headers).is_err());
    headers.remove(header::CONTENT_LENGTH);
    headers.insert(header::TRANSFER_ENCODING, "chunked".parse().unwrap());
    assert!(content_length(&headers).is_err());
    headers.remove(header::TRANSFER_ENCODING);
    headers.insert(header::CONTENT_ENCODING, "gzip".parse().unwrap());
    assert!(content_length(&headers).is_err());
}

#[tokio::test]
async fn enforce_exact_length_and_utf8() {
    let body = || Full::new(Bytes::from_static(b"{}"));
    assert_eq!(read_body(body(), 2).await.unwrap().as_slice(), b"{}");
    assert!(read_body(body(), 1).await.is_err());
    assert!(read_body(body(), 3).await.is_err());
    let invalid = Full::new(Bytes::from_static(&[0xff]));
    assert!(read_body(invalid, 1).await.is_err());
}

#[tokio::test]
async fn speculative_reservations_charge_peak_until_last_response_clone_drops() {
    let pool = Arc::new(Semaphore::new(16));
    let state = RequestState::new(pool.clone());
    let bytes = REQUEST
        .scope(state, async {
            reserve_response(8).unwrap();
            reserve_response(12).unwrap();
            reserve_response(6).unwrap();
            assert_eq!(pool.available_permits(), 4);
            assert!(matches!(reserve_response(17), Err(Error::RequestThrottled)));
            let data = Bytes::from_static(b"hello");
            hold_response(data)
        })
        .await;
    let clone = bytes.clone();
    drop(bytes);
    assert_eq!(pool.available_permits(), 4);
    drop(clone);
    assert_eq!(pool.available_permits(), 16);
}

#[tokio::test]
async fn response_holds_account_and_global_budget_together() {
    let global = Arc::new(Semaphore::new(8192));
    let account = Arc::new(Semaphore::new(6144));
    let state = RequestState::new(global.clone());
    let bytes = REQUEST
        .scope(state, async {
            account_response(account.clone()).unwrap();
            assert_eq!(reserve_response(6145), Err(Error::RequestThrottled));
            assert_eq!(global.available_permits(), 4096);
            reserve_response(6144).unwrap();
            hold_response(Bytes::from_static(b"encoded"))
        })
        .await;
    assert_eq!(account.available_permits(), 0);
    assert_eq!(global.available_permits(), 2048);
    drop(bytes);
    assert_eq!(account.available_permits(), 6144);
    assert_eq!(global.available_permits(), 8192);
}

#[tokio::test]
async fn cancellation_releases_reservations_and_records_redacted_metric() {
    let pool = Arc::new(Semaphore::new(16));
    let metrics = Metrics::default();
    let mut audit = Audit::new(&metrics, false);
    audit.action = "ReceiveMessage".into();
    let state = RequestState::new(pool.clone());
    REQUEST
        .scope(state, async {
            reserve_response(12).unwrap();
            authorized_scope("arn:aws:sqs:region:123456789012:private");
            drop(audit);
        })
        .await;
    assert_eq!(pool.available_permits(), 16);
    let text = metrics.render();
    assert!(text.contains("action=\"ReceiveMessage\",codec=\"json\",result=\"cancelled\""));
    assert!(!text.contains("private"));
    assert!(!text.contains("123456789012"));
}
