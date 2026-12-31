use super::*;

fn spec(content: bool) -> Spec {
    Spec {
        fifo: true,
        content_dedup: content,
        ..Spec::default()
    }
}

fn send(group: &str, body: &str) -> Value {
    json!({"MessageBody":body,"MessageGroupId":group,"MessageDeduplicationId":body})
}

#[tokio::test]
async fn dedup_survives_delete_and_purge_but_expires_without_refresh() {
    let (s, now, ps) = open().await;
    let q = s.create(ACCOUNT, "jobs.fifo", spec(false)).await.unwrap();
    let a = send("a", "first");
    let b = send("b", "first");
    let (one, other) = tokio::join!(s.send(&q, &a, "u"), s.send(&q, &b, "u"));
    let one = one.unwrap();
    assert_eq!(one, other.unwrap());
    assert_eq!(one["SequenceNumber"], "1");
    let only = s.claim(&q, &json!({}), 10, None).await.unwrap();
    assert_eq!(only.len(), 1);
    s.ack(&q, only[0]["ReceiptHandle"].as_str().unwrap(), None)
        .await
        .unwrap();
    let appends = s.stats.appends.load(Ordering::Relaxed);
    assert_eq!(s.send(&q, &a, "u").await.unwrap(), one);
    s.purge(&q).await.unwrap();
    let q = s.resolve(ACCOUNT, "jobs.fifo").await.unwrap();
    now.fetch_add(299_999, Ordering::SeqCst);
    assert_eq!(s.send(&q, &b, "u").await.unwrap(), one);
    assert_eq!(s.stats.appends.load(Ordering::Relaxed), appends);
    now.fetch_add(1, Ordering::SeqCst);
    let next = s.send(&q, &a, "u").await.unwrap();
    assert_ne!(one["MessageId"], next["MessageId"]);
    assert_eq!(next["SequenceNumber"], "2");
    now.fetch_add(300_000, Ordering::SeqCst);
    s.sweep().await.unwrap();
    assert!(s.rows(&q.group, b"fd", None, 1).await.unwrap().is_empty());
    assert!(s.rows(&q.group, b"fx", None, 1).await.unwrap().is_empty());
    ps.close().await.unwrap();
}

#[tokio::test]
async fn content_dedup_is_body_only_with_explicit_override_and_id_bounds() {
    let (s, _, ps) = open().await;
    let q = s.create(ACCOUNT, "hash.fifo", spec(true)).await.unwrap();
    let input = json!({"MessageBody":"abc","MessageGroupId":"a"});
    let first = s.send(&q, &input, "u").await.unwrap();
    let mut other = input.clone();
    other["MessageGroupId"] = json!("b");
    other["MessageAttributes"] = json!({"attr":{"DataType":"String","StringValue":"x"}});
    assert_eq!(s.send(&q, &other, "u").await.unwrap(), first);
    let next = s.send(&q, &send("a", "abc"), "u").await.unwrap();
    assert_ne!(first["MessageId"], next["MessageId"]);
    for bad in [
        json!({"MessageBody":"abc"}),
        json!({"MessageBody":"abc","MessageGroupId":"a","DelaySeconds":0}),
    ] {
        assert!(s.send(&q, &bad, "u").await.is_err());
    }
    for invalid in ["", "bad id", &"x".repeat(129), "水"] {
        let mut bad = input.clone();
        bad["MessageDeduplicationId"] = json!(invalid);
        assert_eq!(
            s.send(&q, &bad, "u").await,
            Err(Error::InvalidParameterValue)
        );
    }
    let messages = s
        .claim(&q, &json!({"AttributeNames":["All"]}), 10, None)
        .await
        .unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[0]["Attributes"]["MessageDeduplicationId"],
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(messages[1]["Attributes"]["SequenceNumber"], "2");
    ps.close().await.unwrap();
}

fn bodies(messages: &[Value]) -> Vec<&str> {
    messages
        .iter()
        .map(|m| m["Body"].as_str().unwrap())
        .collect()
}

fn handle(m: &Value) -> &str {
    m["ReceiptHandle"].as_str().unwrap()
}

#[tokio::test]
async fn partial_window_blocks_successors_while_other_groups_progress() {
    let (s, now, ps) = open().await;
    let q = s
        .create(ACCOUNT, "ordered.fifo", spec(false))
        .await
        .unwrap();
    for (g, text) in [
        ("x", "one"),
        ("y", "other"),
        ("x", "two"),
        ("x", "three"),
        ("x", "four"),
    ] {
        s.send(&q, &send(g, text), "u").await.unwrap();
    }
    let window = s.claim(&q, &json!({}), 3, Some(10)).await.unwrap();
    assert_eq!(bodies(&window), ["one", "two", "three"]);
    let other = s.claim(&q, &json!({}), 10, Some(60)).await.unwrap();
    assert_eq!(bodies(&other), ["other"]);
    s.ack(&q, handle(&window[1]), None).await.unwrap();
    s.ack(&q, handle(&window[2]), Some(30)).await.unwrap();
    assert!(s.claim(&q, &json!({}), 10, None).await.unwrap().is_empty());
    now.fetch_add(10_500, Ordering::SeqCst);
    let retry = s.claim(&q, &json!({}), 10, Some(60)).await.unwrap();
    assert_eq!(bodies(&retry), ["one"]);
    s.ack(&q, handle(&window[0]), None).await.unwrap();
    s.ack(&q, handle(&window[2]), Some(0)).await.unwrap();
    assert!(s.claim(&q, &json!({}), 10, None).await.unwrap().is_empty());
    s.ack(&q, handle(&retry[0]), None).await.unwrap();
    let rest = s.claim(&q, &json!({}), 10, None).await.unwrap();
    assert_eq!(bodies(&rest), ["three", "four"]);
    ps.close().await.unwrap();
}

#[tokio::test]
async fn delay_is_retroactive_for_unreceived_members_only() {
    let (s, now, ps) = open().await;
    let q = s.create(ACCOUNT, "delay.fifo", spec(false)).await.unwrap();
    for body in ["one", "two", "three"] {
        s.send(&q, &send("g", body), "u").await.unwrap();
    }
    let first = s.claim(&q, &json!({}), 1, None).await.unwrap();
    s.update(
        &q,
        "SetQueueAttributes",
        &json!({"Attributes":{"DelaySeconds":"9"}}),
    )
    .await
    .unwrap();
    s.ack(&q, handle(&first[0]), Some(0)).await.unwrap();
    let retry = s.claim(&q, &json!({}), 3, None).await.unwrap();
    assert_eq!(bodies(&retry), ["one"]);
    s.ack(&q, handle(&retry[0]), None).await.unwrap();
    assert!(s.claim(&q, &json!({}), 3, None).await.unwrap().is_empty());
    let attrs = s
        .attributes(&q, &json!({"AttributeNames":["All"]}), "arn")
        .await
        .unwrap();
    assert_eq!(
        attrs["Attributes"]["ApproximateNumberOfMessagesDelayed"],
        "2"
    );
    now.fetch_add(1_500, Ordering::SeqCst);
    s.update(
        &q,
        "SetQueueAttributes",
        &json!({"Attributes":{"DelaySeconds":"1"}}),
    )
    .await
    .unwrap();
    let rest = s.claim(&q, &json!({}), 3, None).await.unwrap();
    assert_eq!(bodies(&rest), ["two", "three"]);
    ps.close().await.unwrap();
}

#[tokio::test]
async fn same_attempt_recovers_handles_without_recount_or_mutation_replay() {
    let (s, now, ps) = open().await;
    let q = s
        .create(ACCOUNT, "attempt.fifo", spec(false))
        .await
        .unwrap();
    for text in ["one", "two", "three"] {
        s.send(&q, &send("g", text), "u").await.unwrap();
    }
    let input = json!({"ReceiveRequestAttemptId":"try1","AttributeNames":["All"]});
    let (a, b) = tokio::join!(
        s.claim(&q, &input, 2, Some(10)),
        s.claim(&q, &input, 2, Some(10))
    );
    let first = a.unwrap();
    assert_eq!(b.unwrap(), first);
    assert_eq!(bodies(&first), ["one", "two"]);
    now.fetch_add(9_000, Ordering::SeqCst);
    assert_eq!(s.claim(&q, &input, 2, Some(10)).await.unwrap(), first);
    assert_eq!(
        s.claim(&q, &input, 1, Some(10)).await,
        Err(Error::InvalidParameterValue)
    );
    now.fetch_add(2_000, Ordering::SeqCst);
    assert!(s.claim(&q, &json!({}), 10, None).await.unwrap().is_empty());
    s.ack(&q, handle(&first[1]), Some(20)).await.unwrap();
    assert_eq!(
        s.claim(&q, &input, 2, Some(10)).await,
        Err(Error::InvalidParameterValue)
    );
    s.ack(&q, handle(&first[0]), None).await.unwrap();
    assert_eq!(
        s.claim(&q, &input, 2, Some(10)).await,
        Err(Error::InvalidParameterValue)
    );
    s.purge(&q).await.unwrap();
    let q = s.resolve(ACCOUNT, "attempt.fifo").await.unwrap();
    s.send(&q, &send("g", "new"), "u").await.unwrap();
    assert_eq!(
        s.claim(&q, &input, 2, Some(10)).await,
        Err(Error::InvalidParameterValue)
    );
    now.fetch_add(289_000, Ordering::SeqCst);
    assert_eq!(
        bodies(&s.claim(&q, &input, 2, Some(10)).await.unwrap()),
        ["new"]
    );
    ps.close().await.unwrap();
}

#[tokio::test]
async fn released_head_does_not_starve_another_group() {
    let (s, _, ps) = open().await;
    let q = s.create(ACCOUNT, "rotate.fifo", spec(false)).await.unwrap();
    for (group, text) in [("x", "one"), ("y", "two")] {
        s.send(&q, &send(group, text), "u").await.unwrap();
    }
    for expected in ["one", "two", "one", "two"] {
        let msg = s.claim(&q, &json!({}), 1, Some(0)).await.unwrap();
        assert_eq!(bodies(&msg), [expected]);
    }
    ps.close().await.unwrap();
}

#[tokio::test]
async fn empty_attempt_is_only_recorded_on_the_final_poll() {
    let (s, _, ps) = open().await;
    let q = s.create(ACCOUNT, "empty.fifo", spec(false)).await.unwrap();
    let input = json!({"ReceiveRequestAttemptId":"empty"});
    assert_eq!(
        s.poll_claim(&q, &input, 1, None, false).await.unwrap(),
        None
    );
    assert!(s.claim(&q, &input, 1, None).await.unwrap().is_empty());
    s.send(&q, &send("g", "one"), "u").await.unwrap();
    assert_eq!(
        s.poll_claim(&q, &input, 1, None, false).await.unwrap(),
        Some(vec![])
    );
    let next = json!({"ReceiveRequestAttemptId":"next"});
    let msg = s.claim(&q, &next, 1, Some(30)).await.unwrap();
    s.ack(&q, handle(&msg[0]), Some(30)).await.unwrap();
    assert_eq!(
        s.claim(&q, &next, 1, Some(30)).await,
        Err(Error::InvalidParameterValue)
    );
    ps.close().await.unwrap();
}

#[tokio::test]
async fn lost_claim_reply_recovers_identical_receipt_and_expiry_rejects_reuse() {
    let (mut s, now, ps) = open().await;
    let q = s.create(ACCOUNT, "lost.fifo", spec(false)).await.unwrap();
    s.send(&q, &send("g", "one"), "u").await.unwrap();
    let fault = Arc::new(Interrupt {
        ps: ps.clone(),
        remaining: AtomicU64::new(1),
        committed: Notify::new(),
    });
    s.kv = PartitionClient::direct(fault.clone());
    let input = json!({"ReceiveRequestAttemptId":"response-lost", "AttributeNames":["All"]});
    tokio::select! {
        _ = fault.committed.notified() => (),
        _ = s.claim(&q,&input,1,Some(10)) => panic!("missing interruption"),
    }
    s.kv = PartitionClient::direct(ps.clone());
    let first = s.claim(&q, &input, 1, Some(10)).await.unwrap();
    assert_eq!(first[0]["Attributes"]["ApproximateReceiveCount"], "1");
    assert_eq!(s.claim(&q, &input, 1, Some(10)).await.unwrap(), first);
    now.fetch_add(10_500, Ordering::SeqCst);
    assert_eq!(
        s.claim(&q, &input, 1, Some(10)).await,
        Err(Error::InvalidParameterValue)
    );
    let next = s.claim(&q, &json!({}), 1, None).await.unwrap();
    assert_ne!(handle(&first[0]), handle(&next[0]));
    ps.close().await.unwrap();
}

#[tokio::test]
async fn randomized_group_windows_match_the_oldest_unresolved_prefix() {
    let (s, now, ps) = open().await;
    let q = s.create(ACCOUNT, "model.fifo", spec(false)).await.unwrap();
    let input = json!({"AttributeNames":["All"]});
    let mut groups: [Vec<(String, u64)>; 4] = Default::default();
    let mut seed = 0x7a65_9a3bu32;
    let mut rand = || {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed as usize
    };
    for i in 0..64 {
        let g = rand() % groups.len();
        let body = format!("body-{i}");
        s.send(&q, &send(&g.to_string(), &body), "u").await.unwrap();
        groups[g].push((body, 0));
    }
    for step in 0..100 {
        let t = now.fetch_add(1500, Ordering::SeqCst) + 1500;
        let limit = rand() % 10 + 1;
        let window = s.claim(&q, &input, limit, Some(3)).await.unwrap();
        let available = groups
            .iter()
            .map(|group| group.iter().take_while(|(_, until)| *until <= t).count())
            .sum::<usize>();
        assert_eq!(window.len(), available.min(limit), "step {step}");
        let mut offsets = [0; 4];
        for m in &window {
            let group: usize = m["Attributes"]["MessageGroupId"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            let (body, until) = &mut groups[group][offsets[group]];
            assert_eq!(m["Body"].as_str().unwrap(), body);
            assert!(*until <= t);
            *until = t + 3500;
            offsets[group] += 1;
        }
        // Delete, release and extend independent members out of order. In the
        // final rounds drain every remaining lease rather than creating more.
        for m in window.iter().rev() {
            let g: usize = m["Attributes"]["MessageGroupId"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            let group = &mut groups[g];
            let i = group
                .iter()
                .position(|(body, _)| m["Body"] == *body)
                .unwrap();
            match if step < 65 { rand() % 5 } else { 0 } {
                0 | 1 => {
                    s.ack(&q, handle(m), None).await.unwrap();
                    group.remove(i);
                }
                2 => {
                    s.ack(&q, handle(m), Some(0)).await.unwrap();
                    group[i].1 = 0;
                }
                3 => {
                    s.ack(&q, handle(m), Some(6)).await.unwrap();
                    group[i].1 = t + 6500;
                }
                _ => (),
            }
        }
    }
    assert!(groups.iter().all(Vec::is_empty));
    ps.close().await.unwrap();
}

#[tokio::test]
async fn sequence_exceeds_u64_and_expired_members_leave_no_head() {
    let (s, now, ps) = open().await;
    let mut settings = spec(false);
    settings.retention = 60;
    let q = s.create(ACCOUNT, "wide.fifo", settings).await.unwrap();
    let key = q.group.key(b"S");
    let last = s.required::<u128>(key.clone()).await.unwrap();
    let base = u128::from(u64::MAX);
    s.commit(&[store::put(key, &base, Some(last.rev)).unwrap()])
        .await
        .unwrap();
    let first = s.send(&q, &send("g", "a"), "u").await.unwrap();
    assert_eq!(first["SequenceNumber"], (base + 1).to_string());
    let first = s.claim(&q, &json!({}), 1, Some(120)).await.unwrap();
    now.fetch_add(30_000, Ordering::SeqCst);
    s.send(&q, &send("g", "b"), "u").await.unwrap();
    now.fetch_add(30_500, Ordering::SeqCst);
    let next = s.claim(&q, &json!({}), 1, None).await.unwrap();
    assert_eq!(bodies(&next), ["b"]);
    s.ack(&q, handle(&first[0]), None).await.unwrap();
    s.ack(&q, handle(&next[0]), None).await.unwrap();
    for tag in *b"LPBUV" {
        assert!(
            s.rows(&q.group, &keys::row(q.generation, tag), None, 1)
                .await
                .unwrap()
                .is_empty()
        );
    }
    ps.close().await.unwrap();
}
