use super::*;

#[tokio::test]
async fn reverse_listing_checks_principal_filter_epoch_and_create() {
    let (s, _, ps) = open().await;
    let b = queue(&s, "b").await;
    for name in ["a", "c", "d"] {
        let mut spec = Spec::default();
        spec.apply(&[("RedrivePolicy".into(), route("b", 1))].into())
            .unwrap();
        s.create(ACCOUNT, name, spec).await.unwrap();
    }
    let (first, token) = s
        .sources(&b, "p", Some(1), None, |n| n != "a")
        .await
        .unwrap();
    assert_eq!(first, ["c"]);
    let token = token.unwrap();
    assert!(
        s.sources(&b, "other", Some(1), Some(&token), |_| true)
            .await
            .is_err()
    );
    assert_eq!(
        s.sources(&b, "p", Some(1), Some(&token), |_| true)
            .await
            .unwrap()
            .0,
        ["d"]
    );
    let a = s.resolve(ACCOUNT, "a").await.unwrap();
    s.delete_queue(&a).await.unwrap();
    assert!(matches!(
        s.sources(&b, "p", Some(1), Some(&token), |_| true).await,
        Err(Error::InvalidNextToken)
    ));
    ps.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_opposite_edges_cannot_both_commit() {
    let (s, _, ps) = open().await;
    let a = queue(&s, "a").await;
    let b = queue(&s, "b").await;
    let (x, y) = tokio::join!(attach(&s, &a, "b", 1), attach(&s, &b, "a", 1));
    assert_ne!(x.is_ok(), y.is_ok());
    ps.close().await.unwrap();
}

fn arn(name: &str) -> String {
    format!("arn:aws:sqs:us-east-1:{ACCOUNT}:{name}")
}
fn route(name: &str, count: u64) -> String {
    json!({"deadLetterTargetArn":arn(name),"maxReceiveCount":count}).to_string()
}
async fn set(s: &Store, q: &Queue, attrs: Value) -> Result<()> {
    s.update(q, "SetQueueAttributes", &json!({"Attributes":attrs}))
        .await
}
async fn queue(s: &Store, name: &str) -> Queue {
    let spec = Spec {
        fifo: name.ends_with(".fifo"),
        ..Spec::default()
    };
    s.create(ACCOUNT, name, spec).await.unwrap()
}
async fn attach(s: &Store, q: &Queue, target: &str, n: u64) -> Result<()> {
    set(s, q, json!({"RedrivePolicy":route(target,n)})).await
}
#[tokio::test]
async fn policies_are_strict_and_default_to_ten() {
    let (s, _, ps) = open().await;
    let a = queue(&s, "a").await;
    let _b = queue(&s, "b").await;
    for policy in [
        route("b", 0),
        route("b", 1001),
        route("a", 1),
        route("missing", 1),
        route("b", 1).replace(ACCOUNT, "000000000000"),
        route("b", 1).replace("east", "west"),
        route("b", 1).replace("{", r#"{"maxReceiveCount":3,"#),
        route("b", 1).replace("{", r#"{"extra":3,"#),
    ] {
        assert!(
            matches!(
                set(&s, &a, json!({"RedrivePolicy":policy})).await,
                Err(Error::InvalidAttributeValue)
            ),
            "{policy}"
        );
    }
    set(
        &s,
        &a,
        json!({"RedrivePolicy":json!({"deadLetterTargetArn":arn("b")}).to_string()}),
    )
    .await
    .unwrap();
    let result = s
        .attributes(&a, &json!({"AttributeNames":["RedrivePolicy"]}), &arn("a"))
        .await
        .unwrap();
    let policy: Value =
        serde_json::from_str(result["Attributes"]["RedrivePolicy"].as_str().unwrap()).unwrap();
    assert_eq!(policy["maxReceiveCount"], 10);
    ps.close().await.unwrap();
}
#[tokio::test]
async fn allow_policy_cycles_and_referenced_deletion() {
    let (s, _, ps) = open().await;
    let a = queue(&s, "a").await;
    let b = queue(&s, "b").await;
    let c = queue(&s, "c").await;
    let f = queue(&s, "f.fifo").await;
    assert!(attach(&s, &f, "b", 1).await.is_err());
    let by = json!({"redrivePermission":"byQueue","sourceQueueArns":[arn("a")]});
    set(&s, &b, json!({"RedriveAllowPolicy":by.to_string()}))
        .await
        .unwrap();
    assert!(attach(&s, &c, "b", 1).await.is_err());
    attach(&s, &a, "b", 1000).await.unwrap();
    attach(&s, &b, "c", 1).await.unwrap();
    assert!(attach(&s, &c, "a", 1).await.is_err());
    assert!(s.delete_queue(&b).await.is_err());
    set(&s, &a, json!({"RedrivePolicy":""})).await.unwrap();
    s.delete_queue(&b).await.unwrap();
    s.delete_queue(&c).await.unwrap();
    ps.close().await.unwrap();
}
fn all() -> Value {
    json!({"AttributeNames":["All"]})
}
async fn pair(s: &Store) -> (Queue, Queue) {
    let a = queue(s, "a").await;
    let b = queue(s, "b").await;
    attach(s, &a, "b", 1).await.unwrap();
    s.send(&a, &json!({"MessageBody":"move"}), "sender")
        .await
        .unwrap();
    assert_eq!(s.claim(&a, &all(), 1, Some(0)).await.unwrap().len(), 1);
    (a, b)
}
#[tokio::test]
async fn standard_original_retention_and_local_threshold() {
    let (s, now, ps) = open().await;
    let (a, b) = pair(&s).await;
    let c = queue(&s, "c").await;
    attach(&s, &b, "c", 1).await.unwrap();
    set(&s, &c, json!({"MessageRetentionPeriod":"60"}))
        .await
        .unwrap();
    let sent = now.fetch_add(40_000, Ordering::SeqCst);
    assert!(s.claim(&a, &all(), 1, None).await.unwrap().is_empty());
    let msg = s.claim(&b, &all(), 1, Some(0)).await.unwrap();
    assert_eq!(msg[0]["Attributes"]["ApproximateReceiveCount"], "2");
    assert_eq!(msg[0]["Attributes"]["DeadLetterQueueSourceArn"], arn("a"));
    assert_eq!(msg[0]["Attributes"]["SentTimestamp"], sent.to_string());
    assert!(s.claim(&b, &all(), 1, None).await.unwrap().is_empty());
    now.fetch_add(21_000, Ordering::SeqCst);
    assert!(s.claim(&c, &all(), 1, None).await.unwrap().is_empty());
    ps.close().await.unwrap();
}
#[tokio::test]
async fn fifo_head_released_only_after_settlement_and_timestamp_reset() {
    let (mut s, now, ps) = open().await;
    let a = queue(&s, "a.fifo").await;
    let b = queue(&s, "b.fifo").await;
    attach(&s, &a, "b.fifo", 1).await.unwrap();
    for body in ["first", "second"] {
        s.send(
            &a,
            &json!({"MessageBody":body,"MessageGroupId":"same","MessageDeduplicationId":body}),
            "sender",
        )
        .await
        .unwrap();
    }
    let first = s.claim(&a, &all(), 1, Some(0)).await.unwrap();
    now.fetch_add(1000, Ordering::SeqCst);
    interrupt_claim(&mut s, &ps, &a, 1).await;
    assert!(s.claim(&a, &all(), 10, None).await.unwrap().is_empty());
    s.sweep().await.unwrap();
    let msg = s.claim(&b, &all(), 10, None).await.unwrap();
    assert_eq!(
        msg[0]["Attributes"]["MessageDeduplicationId"],
        first[0]["MessageId"]
    );
    assert_eq!(
        msg[0]["Attributes"]["SentTimestamp"],
        now.load(Ordering::SeqCst).to_string()
    );
    assert_eq!(
        s.claim(&a, &all(), 10, None).await.unwrap()[0]["Body"],
        "second"
    );
    ps.close().await.unwrap();
}
async fn interrupt_claim(s: &mut Store, ps: &Arc<PartitionStore>, q: &Queue, step: u64) {
    let fault = Arc::new(Interrupt {
        ps: ps.clone(),
        remaining: AtomicU64::new(step),
        committed: Notify::new(),
    });
    s.kv = PartitionClient::direct(fault.clone());
    let input = all();
    tokio::select! {
        _=fault.committed.notified()=>(),
        result=s.claim(q,&input,1,None)=>panic!("missed commit {step}: {result:?}"),
    }
    s.kv = PartitionClient::direct(ps.clone());
}
#[tokio::test]
async fn restart_after_each_transfer_write_and_early_destination_delete() {
    for step in 1..=4 {
        let (mut s, now, ps) = open().await;
        let (a, b) = pair(&s).await;
        interrupt_claim(&mut s, &ps, &a, step).await;
        if step == 3 {
            let msg = s.claim(&b, &all(), 1, None).await.unwrap();
            s.ack(&b, msg[0]["ReceiptHandle"].as_str().unwrap(), None)
                .await
                .unwrap();
        }
        now.fetch_add(61_000, Ordering::SeqCst);
        for _ in 0..3 {
            s.sweep().await.unwrap();
        }
        assert!(s.claim(&a, &all(), 1, None).await.unwrap().is_empty());
        assert_eq!(
            s.claim(&b, &all(), 10, None).await.unwrap().len(),
            usize::from(step != 3)
        );
        ps.close().await.unwrap();
    }
}
#[tokio::test]
async fn purge_fences_pre_reservation_and_settles_existing_reservations() {
    for (step, purge_source) in [(1, false), (2, false), (3, false), (1, true), (2, true)] {
        let (mut s, _, ps) = open().await;
        let (a, b) = pair(&s).await;
        interrupt_claim(&mut s, &ps, &a, step).await;
        s.purge(if purge_source { &a } else { &b }).await.unwrap();
        for _ in 0..3 {
            s.sweep().await.unwrap();
        }
        let a = s.resolve(ACCOUNT, "a").await.unwrap();
        let b = s.resolve(ACCOUNT, "b").await.unwrap();
        if step == 1 && !purge_source {
            assert!(s.claim(&b, &all(), 1, None).await.unwrap().is_empty());
            set(&s, &a, json!({"RedrivePolicy":""})).await.unwrap();
            assert_eq!(
                s.claim(&a, &all(), 1, None).await.unwrap()[0]["Body"],
                "move"
            );
        } else {
            assert!(s.claim(&a, &all(), 1, None).await.unwrap().is_empty());
            assert_eq!(
                s.claim(&b, &all(), 10, None).await.unwrap().len(),
                usize::from(purge_source)
            );
        }
        assert!(s.rows(&a.group, b"xo/", None, 1).await.unwrap().is_empty());
        assert!(s.rows(&b.group, b"x", None, 1).await.unwrap().is_empty());
        ps.close().await.unwrap();
    }
}
#[tokio::test]
async fn topology_interruption_converges_at_each_decision_boundary() {
    for step in 1..=7 {
        let (mut s, _, ps) = open().await;
        let a = queue(&s, "a").await;
        let b = queue(&s, "b").await;
        let fault = Arc::new(Interrupt {
            ps: ps.clone(),
            remaining: AtomicU64::new(step),
            committed: Notify::new(),
        });
        s.kv = PartitionClient::direct(fault.clone());
        tokio::select! {
            _=fault.committed.notified()=>(),
            r=attach(&s,&a,"b",1)=>panic!("missed commit {step}: {r:?}"),
        }
        s.kv = PartitionClient::direct(ps.clone());
        s.sweep().await.unwrap();
        assert_eq!(s.current(&a).await.unwrap().target, Some(b.id));
        assert_eq!(
            s.sources(&b, "p", None, None, |_| true).await.unwrap().0,
            ["a"]
        );
        assert!(s.rows(&a.dir, b"O/", None, 1).await.unwrap().is_empty());
        ps.close().await.unwrap();
    }
}
#[tokio::test]
async fn delete_source_settles_inbound_before_unlinking_target() {
    let (mut s, _, ps) = open().await;
    let (a, b) = pair(&s).await;
    interrupt_claim(&mut s, &ps, &a, 2).await;
    s.delete_queue(&a).await.unwrap();
    assert_eq!(
        s.claim(&b, &all(), 1, None).await.unwrap()[0]["Body"],
        "move"
    );
    s.delete_queue(&b).await.unwrap();
    ps.close().await.unwrap();
}
#[tokio::test]
async fn poison_backlog_does_not_exhaust_the_conflict_retry_budget() {
    let (s, _, ps) = open().await;
    let a = queue(&s, "a").await;
    let _b = queue(&s, "b").await;
    attach(&s, &a, "b", 1).await.unwrap();
    for _ in 0..12 {
        s.send(&a, &json!({"MessageBody":"poison"}), "sender")
            .await
            .unwrap();
    }
    for n in [10, 2] {
        assert_eq!(s.claim(&a, &all(), n, Some(0)).await.unwrap().len(), n);
    }
    assert!(s.claim(&a, &all(), 10, None).await.unwrap().is_empty());
    ps.close().await.unwrap();
}
#[tokio::test]
async fn abort_after_racing_attribute_write_does_not_strand_an_outbox() {
    let (mut s, _, ps) = open().await;
    let (a, b) = pair(&s).await;
    interrupt_claim(&mut s, &ps, &a, 1).await;
    let fault = Arc::new(Interrupt {
        ps: ps.clone(),
        remaining: AtomicU64::new(1),
        committed: Notify::new(),
    });
    s.kv = PartitionClient::direct(fault.clone());
    tokio::select! {
        _=fault.committed.notified()=>(),
        r=attach(&s,&a,"b",3)=>panic!("expected graph intent: {r:?}"),
    }
    s.kv = PartitionClient::direct(ps.clone());
    set(&s, &a, json!({"VisibilityTimeout":"123"}))
        .await
        .unwrap();
    for _ in 0..4 {
        s.sweep().await.unwrap();
    }
    assert_eq!(s.current(&a).await.unwrap().spec.visibility, 123);
    assert_eq!(s.claim(&b, &all(), 10, None).await.unwrap().len(), 1);
    ps.close().await.unwrap();
}
#[tokio::test]
async fn retention_reduction_before_copy_is_terminal_even_if_extended_again() {
    let (mut s, now, ps) = open().await;
    let (a, b) = pair(&s).await;
    interrupt_claim(&mut s, &ps, &a, 2).await;
    now.fetch_add(61_000, Ordering::SeqCst);
    for seconds in ["60", "3600"] {
        set(&s, &a, json!({"MessageRetentionPeriod":seconds}))
            .await
            .unwrap();
    }
    for _ in 0..3 {
        s.sweep().await.unwrap();
    }
    assert!(s.claim(&b, &all(), 10, None).await.unwrap().is_empty());
    assert_eq!(s.stats.transfer_expired.load(Ordering::Relaxed), 1);
    ps.close().await.unwrap();
}
#[tokio::test]
async fn stale_copy_cannot_republish_after_consumption_and_evidence_collection() {
    let (mut s, _, ps) = open().await;
    let log = Arc::new(Log {
        hold_offset: Some(2),
        ..Log::default()
    });
    s.log = log.clone();
    let (a, b) = pair(&s).await;
    let helper = async {
        log.appended.notified().await;
        s.settle(&a, true).await.unwrap();
        let msg = s.claim(&b, &all(), 1, None).await.unwrap();
        s.ack(&b, msg[0]["ReceiptHandle"].as_str().unwrap(), None)
            .await
            .unwrap();
        s.collect_applied(&a.dir, b.id).await.unwrap();
        assert!(s.rows(&b.group, b"xa/", None, 1).await.unwrap().is_empty());
        log.release.notify_one();
    };
    let input = all();
    let (result, ()) = tokio::join!(s.claim(&a, &input, 1, None), helper);
    assert!(result.unwrap().is_empty());
    assert!(s.claim(&b, &input, 1, None).await.unwrap().is_empty());
    assert_eq!(s.stats.transfers.load(Ordering::Relaxed), 1);
    ps.close().await.unwrap();
}
#[tokio::test]
async fn allow_list_validation_and_retarget_are_atomic() {
    let (s, _, ps) = open().await;
    let a = queue(&s, "a").await;
    let b = queue(&s, "b").await;
    let c = queue(&s, "c").await;
    for bad in [
        json!({"redrivePermission":"allowAll","sourceQueueArns":[]}),
        json!({"redrivePermission":"byQueue"}),
        json!({"redrivePermission":"byQueue","sourceQueueArns":[arn("a"),arn("a")]}),
        json!({"redrivePermission":"byQueue","sourceQueueArns":(0..11).map(|i|arn(&format!("queue{i}"))).collect::<Vec<_>>()}),
    ] {
        assert_eq!(
            set(&s, &b, json!({"RedriveAllowPolicy":bad.to_string()})).await,
            Err(Error::InvalidAttributeValue)
        );
    }
    let deny = json!({"RedriveAllowPolicy":r#"{"redrivePermission":"denyAll"}"#});
    set(&s, &c, deny.clone()).await.unwrap();
    attach(&s, &a, "b", 2).await.unwrap();
    assert!(set(&s, &b, deny).await.is_err());
    assert!(
        set(
            &s,
            &a,
            json!({"VisibilityTimeout":"100","RedrivePolicy":route("c",1)})
        )
        .await
        .is_err()
    );
    assert_eq!(s.current(&a).await.unwrap().spec.visibility, 30);
    set(&s, &c, json!({"RedriveAllowPolicy":""})).await.unwrap();
    attach(&s, &a, "c", 1).await.unwrap();
    s.delete_queue(&b).await.unwrap();
    assert_eq!(
        s.sources(&c, "p", None, None, |_| true).await.unwrap().0,
        ["a"]
    );
    ps.close().await.unwrap();
}
#[tokio::test]
async fn visibility_expiry_and_release_move_on_the_third_selection() {
    let (s, now, ps) = open().await;
    let a = queue(&s, "a").await;
    let b = queue(&s, "b").await;
    attach(&s, &a, "b", 2).await.unwrap();
    s.send(&a, &json!({"MessageBody":"retry"}), "sender")
        .await
        .unwrap();
    let first = s.claim(&a, &all(), 1, Some(1)).await.unwrap();
    assert!(s.claim(&a, &all(), 1, None).await.unwrap().is_empty());
    now.fetch_add(1501, Ordering::SeqCst);
    let second = s.claim(&a, &all(), 1, None).await.unwrap();
    assert_eq!(second[0]["Attributes"]["ApproximateReceiveCount"], "2");
    s.ack(&a, second[0]["ReceiptHandle"].as_str().unwrap(), Some(0))
        .await
        .unwrap();
    assert!(s.claim(&a, &all(), 1, None).await.unwrap().is_empty());
    s.ack(&a, first[0]["ReceiptHandle"].as_str().unwrap(), None)
        .await
        .unwrap();
    let moved = s.claim(&b, &all(), 1, None).await.unwrap();
    assert_eq!(moved[0]["Attributes"]["ApproximateReceiveCount"], "3");
    ps.close().await.unwrap();
}
#[tokio::test]
async fn interrupted_routed_create_is_recovered_without_exposing_an_unbound_source() {
    for step in 1..=9 {
        let (mut s, _, ps) = open().await;
        let b = queue(&s, "b").await;
        let fault = Arc::new(Interrupt {
            ps: ps.clone(),
            remaining: AtomicU64::new(step),
            committed: Notify::new(),
        });
        s.kv = PartitionClient::direct(fault.clone());
        let mut spec = Spec::default();
        spec.apply(&[("RedrivePolicy".into(), route("b", 2))].into())
            .unwrap();
        tokio::select! {
            _=fault.committed.notified()=>(),
            _=s.create(ACCOUNT,"a",spec.clone())=>panic!("missed create commit {step}"),
        }
        s.kv = PartitionClient::direct(ps.clone());
        if let Ok(a) = s.resolve(ACCOUNT, "a").await {
            assert_eq!(s.current(&a).await.unwrap().target, Some(b.id));
        }
        s.sweep().await.unwrap();
        let a = s.resolve(ACCOUNT, "a").await.unwrap();
        assert_eq!(s.current(&a).await.unwrap().target, Some(b.id));
        assert_eq!(s.create(ACCOUNT, "a", spec).await.unwrap().id, a.id);
        ps.close().await.unwrap();
    }
}
#[tokio::test]
async fn retention_extended_before_expiry_keeps_a_stalled_copy_live() {
    let (mut s, now, ps) = open().await;
    let (a, b) = pair(&s).await;
    set(&s, &a, json!({"MessageRetentionPeriod":"60"}))
        .await
        .unwrap();
    interrupt_claim(&mut s, &ps, &a, 2).await;
    now.fetch_add(30_000, Ordering::SeqCst);
    set(&s, &a, json!({"MessageRetentionPeriod":"3600"}))
        .await
        .unwrap();
    now.fetch_add(31_000, Ordering::SeqCst);
    for _ in 0..3 {
        s.sweep().await.unwrap();
    }
    assert_eq!(s.claim(&b, &all(), 1, None).await.unwrap().len(), 1);
    ps.close().await.unwrap();
}
#[tokio::test]
async fn unavailable_transfer_does_not_block_other_queue_timers() {
    let (mut s, now, ps) = open().await;
    let (a, _b) = pair(&s).await;
    let unrelated = queue(&s, "unrelated").await;
    s.send(
        &unrelated,
        &json!({"MessageBody":"timer","DelaySeconds":1}),
        "sender",
    )
    .await
    .unwrap();
    interrupt_claim(&mut s, &ps, &a, 2).await;
    let saved = s.log.clone();
    s.log = Arc::new(Log::default());
    assert!(s.delete_queue(&a).await.is_err());
    now.fetch_add(2000, Ordering::SeqCst);
    s.sweep().await.unwrap();
    let attrs = s
        .attributes(
            &unrelated,
            &json!({"AttributeNames":["All"]}),
            &arn("unrelated"),
        )
        .await
        .unwrap();
    assert_eq!(attrs["Attributes"]["ApproximateNumberOfMessages"], "1");
    s.log = saved;
    // The first pass finishes the decision and wraps the directory checkpoint.
    for _ in 0..2 {
        s.sweep().await.unwrap();
    }
    assert!(matches!(
        s.resolve(ACCOUNT, "a").await,
        Err(Error::QueueDoesNotExist)
    ));
    ps.close().await.unwrap();
}
#[tokio::test]
async fn target_size_limit_blocks_copy_without_losing_source() {
    let (s, now, ps) = open().await;
    let a = queue(&s, "a").await;
    let b = queue(&s, "b").await;
    attach(&s, &a, "b", 1).await.unwrap();
    set(&s, &b, json!({"MaximumMessageSize":"1024"}))
        .await
        .unwrap();
    let payload = json!({"MessageBody":"a".repeat(2048)});
    s.send(&a, &payload, "sender").await.unwrap();
    s.claim(&a, &all(), 1, Some(0)).await.unwrap();
    assert!(s.claim(&a, &all(), 1, None).await.unwrap().is_empty());
    assert!(s.claim(&b, &all(), 1, None).await.unwrap().is_empty());
    assert_eq!(s.stats.appends.load(Ordering::Relaxed), 1);
    set(&s, &b, json!({"MaximumMessageSize":"4096"}))
        .await
        .unwrap();
    now.fetch_add(6000, Ordering::SeqCst);
    s.claim(&a, &all(), 1, None).await.unwrap();
    assert_eq!(
        s.claim(&b, &all(), 1, None).await.unwrap()[0]["Body"],
        payload["MessageBody"]
    );
    ps.close().await.unwrap();
}
#[tokio::test]
async fn full_fifo_dlq_backs_off_across_poll_wakeups_and_blocks_successors() {
    let (mut s, now, ps) = open().await;
    let a = queue(&s, "a.fifo").await;
    let b = queue(&s, "b.fifo").await;
    attach(&s, &a, "b.fifo", 1).await.unwrap();
    for body in ["first", "next"] {
        s.send(
            &a,
            &json!({"MessageBody":body,"MessageGroupId":"group","MessageDeduplicationId":body}),
            "sender",
        )
        .await
        .unwrap();
    }
    s.claim(&a, &all(), 1, Some(0)).await.unwrap();
    s.max_live_bytes = 1;
    for _ in 0..4 {
        assert!(
            s.poll_claim(&a, &all(), 10, None, false)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(s.stats.transfer_rejected.load(Ordering::Relaxed), 1);
    s.max_live_bytes = 4096;
    now.fetch_add(6000, Ordering::SeqCst);
    assert!(s.claim(&a, &all(), 1, None).await.unwrap().is_empty());
    assert_eq!(
        s.claim(&b, &all(), 1, None).await.unwrap()[0]["Body"],
        "first"
    );
    assert_eq!(
        s.claim(&a, &all(), 1, None).await.unwrap()[0]["Body"],
        "next"
    );
    ps.close().await.unwrap();
}
