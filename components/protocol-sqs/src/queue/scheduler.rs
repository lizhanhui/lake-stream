use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use futures_util::{StreamExt, stream::FuturesUnordered};
use partition_client::{Key, PartitionKey, Record, Scan};
use serde_json::{Value, json};
use tokio::time::{Duration, sleep, timeout};
use uuid::Uuid;

use super::{
    Guard, Header, Policies, Queue, Store,
    directory::{Cleanup, Name, Phase},
    keys::{self, Group, row},
    settings,
    store::{Version, check, delete, put, retry},
};
use crate::{Error, Result};

pub(super) type Checkpoints = BTreeMap<(PartitionKey, u8), Bytes>;

impl Store {
    pub(crate) async fn purge(&self, q: &Queue) -> Result<()> {
        retry(|| async {
            let mut guard = self.control(q).await?;
            if guard.value.frozen.is_some() {
                return Err(Error::Conflict);
            }
            let now = self.now()?;
            if guard.value.purging || guard.value.purged.is_some_and(|t| now < t + 60_500) {
                return Err(Error::PurgeQueueInProgress);
            }
            guard.value.purging = true;
            self.commit(&[put(q.group.key(b"Q"), &guard.value, Some(guard.rev))?])
                .await
        })
        .await?;
        retry(|| self.finish_purge(q)).await
    }
    pub(super) async fn finish_purge(&self, q: &Queue) -> Result<()> {
        let mut guard = self.control(q).await?;
        if !guard.value.purging {
            return Ok(());
        }
        self.settle(q, true).await?;
        let g = guard.value.generation;
        guard.value.purging = false;
        guard.value.purged = Some(self.now()?);
        guard.value.generation += 1;
        let ops = [
            put(q.group.key(b"Q"), &guard.value, Some(guard.rev))?,
            put(q.group.key(row(g + 1, b'H')), &Header::default(), None)?,
            put(q.group.key(format!("gc/{g}")), &g, None)?,
        ];
        self.commit(&ops).await?;
        self.notify(q.id);
        Ok(())
    }
    pub(crate) async fn update(&self, q: &Queue, action: &str, input: &Value) -> Result<()> {
        if action == "SetQueueAttributes" {
            let attrs = settings::strings(input, "Attributes")?;
            if Policies::changed(&attrs) {
                return self.edit_policies(q, &attrs).await;
            }
        }
        retry(|| async {
            let mut v = self.guard(q).await?;
            let now = self.now()?;
            v.value.floor = v.value.cutoff(now);
            settings::update(&mut v.value.spec, action, input)?;
            v.value.floor = v.value.cutoff(now);
            v.value.modified = now;
            self.commit(&[put(q.group.key(b"Q"), &v.value, Some(v.rev))?])
                .await?;
            self.notify(q.id);
            Ok(())
        })
        .await
    }
    pub(crate) async fn attributes(&self, q: &Queue, input: &Value, arn: &str) -> Result<Value> {
        let Some(names) = input.get("AttributeNames") else {
            return Ok(json!({}));
        };
        let names = names.as_array().ok_or(Error::InvalidParameterValue)?;
        let guard = self.current(q).await?;
        let s = guard.spec;
        let mut h = self
            .required::<Header>(q.group.key(row(guard.generation, b'H')))
            .await?
            .value;
        if s.fifo && s.delay != 0 {
            let never_received = self
                .fifo_delayed(q, guard.generation, s.delay)
                .await?
                .min(h.ready);
            h.ready -= never_received;
            h.delayed += never_received;
        }
        let mut all = json!({
            "VisibilityTimeout":s.visibility.to_string(),"DelaySeconds":s.delay.to_string(),"ReceiveMessageWaitTimeSeconds":s.wait.to_string(),
            "MaximumMessageSize":s.maximum.to_string(),"MessageRetentionPeriod":s.retention.to_string(),"QueueArn":arn,
            "CreatedTimestamp":(guard.created/1000).to_string(),"LastModifiedTimestamp":(guard.modified/1000).to_string(),
            "ApproximateNumberOfMessages":h.ready.to_string(),"ApproximateNumberOfMessagesDelayed":h.delayed.to_string(),
            "ApproximateNumberOfMessagesNotVisible":h.leased.to_string(),"SqsManagedSseEnabled":"false"
        });
        s.policies.attributes(&mut all)?;
        if s.fifo {
            all["FifoQueue"] = json!("true");
            all["ContentBasedDeduplication"] = json!(s.content_dedup.to_string());
            all["DeduplicationScope"] = json!("queue");
            all["FifoThroughputLimit"] = json!("perQueue");
        }
        let mut out = json!({});
        for name in names {
            let key = name.as_str().ok_or(Error::InvalidAttributeName)?;
            if key == "All" {
                out = all.clone()
            } else if !matches!(key, "RedrivePolicy" | "RedriveAllowPolicy")
                || all.get(key).is_some()
            {
                out[key] = all.get(key).ok_or(Error::InvalidAttributeName)?.clone()
            }
        }
        Ok(json!({"Attributes":out}))
    }

    pub(crate) async fn probe(&self, partition: PartitionKey, provision: bool) -> Result<()> {
        let key = Key {
            table: self.table,
            partition,
            row: b"!sqs/format".as_slice().into(),
        };
        let expected = format!("sqs/v1/{}", self.cluster_hash);
        retry(|| async {
            let current = self.get::<String>(key.clone()).await?;
            if current.as_ref().map_or(!provision, |v| v.value != expected) {
                return Err(Error::ServiceUnavailable);
            }
            self.commit(&[put(key.clone(), &expected, current.map(|v| v.rev))?])
                .await?;
            if self.required::<String>(key.clone()).await?.value != expected {
                return Err(Error::ServiceUnavailable);
            }
            Ok(())
        })
        .await
    }

    async fn retired_generation(&self, q: &Queue) -> Result<()> {
        let Some((gc, record)) = self.rows(&q.group, b"gc/", None, 1).await?.pop() else {
            return Ok(());
        };
        let old = Version::<u64>::decode(&record)?.value;
        let guard = self.guard(q).await?;
        if guard.value.generation <= old {
            return Err(Error::ServiceUnavailable);
        }
        let rows = self
            .rows(&q.group, &keys::generation(old), None, 64)
            .await?;
        let mut ops = vec![check(q.group.key(b"Q"), guard.rev)];
        if rows.is_empty() {
            ops.push(delete(gc, record.revision))
        } else {
            ops.push(check(gc, record.revision));
            ops.extend(rows.into_iter().map(|(k, v)| delete(k, v.revision)))
        }
        self.commit(&ops).await
    }
    async fn retired_queue(&self, dir: &Group, key: Key, mut c: Version<Cleanup>) -> Result<()> {
        if self.now()? < c.value.due {
            return Ok(());
        }
        let g = dir.queue(c.value.id);
        let guard = self.required::<Guard>(g.key(b"Q")).await?;
        if guard.value.open || guard.value.id != c.value.id || guard.value.stream != c.value.stream
        {
            return Err(Error::ServiceUnavailable);
        }
        self.collect_applied(dir, c.value.id).await?;
        let mut rows = self.rows(&g, b"g", None, 64).await?;
        if rows.is_empty() && guard.value.spec.fifo {
            rows = self.rows(&g, b"f", None, 64).await?;
        }
        if !rows.is_empty() {
            let mut ops = vec![check(g.key(b"Q"), guard.rev)];
            ops.extend(rows.into_iter().map(|(k, v)| delete(k, v.revision)));
            return self.commit(&ops).await;
        }
        self.log
            .reclaim(&self.stream_name(c.value.id), c.value.stream)
            .await?;
        c.value.due = self.now()? + 86400000;
        self.commit(&[put(key, &c.value, Some(c.rev))?]).await
    }
    async fn maintain_row(&self, dir: &Group, k: Key, v: Record) -> Result<()> {
        if k.row.starts_with(b"C/") {
            return self.retired_queue(dir, k, Version::decode(&v)?).await;
        }
        let n = Version::<Name>::decode(&v)?;
        let name = str::from_utf8(&k.row[2..]).map_err(|_| Error::ServiceUnavailable)?;
        match n.value.phase {
            Phase::Creating | Phase::Deleting => self.advance(dir, name, &n).await,
            Phase::Active => {
                let q = n.value.queue(dir, name)?;
                self.log.verify(&self.stream_name(q.id), q.stream).await?;
                if self.control(&q).await?.value.purging {
                    self.finish_purge(&q).await?;
                }
                self.settle(&q, false).await?;
                self.collect_applied(dir, q.id).await?;
                self.retired_generation(&q).await?;
                if q.fifo() {
                    self.expire_replays(&q).await?;
                }
                self.drain(&q, 16).await
            }
            Phase::Tombstone(_) => Ok(()),
        }
    }

    // One bounded page per kind and scope per pass. The last logical key is
    // only a scheduling hint: losing it or moving the range restarts safely.
    async fn sweep_scope(&self, dir: &Group) -> Result<()> {
        if self
            .kv
            .get(&dir.key(b"A"))
            .await
            .map_err(|_| Error::ServiceUnavailable)?
            .is_none()
        {
            return Ok(());
        }
        // Leave part of the per-account deadline for unrelated queues when
        // a graph participant is waiting on provisioning or a payload copy.
        match timeout(Duration::from_secs(6), self.help_topology(dir)).await {
            Ok(Ok(()) | Err(Error::Conflict)) => (),
            _ => {
                self.stats.sweep_errors.fetch_add(1, Ordering::Relaxed);
                log::warn!("SQS topology repair deferred");
            }
        }
        for prefix in [b"N/", b"C/"] {
            let checkpoint = (dir.partition.clone(), prefix[0]);
            let after = self.maintenance.lock().unwrap().get(&checkpoint).cloned();
            let page = self.rows(dir, prefix, after.as_deref(), 16).await?;
            {
                let mut bookmarks = self.maintenance.lock().unwrap();
                if let Some((last, _)) = page.last() {
                    bookmarks.insert(checkpoint, last.row.clone());
                } else {
                    bookmarks.remove(&checkpoint);
                }
            }
            let mut work = FuturesUnordered::new();
            for (key, record) in page {
                work.push(self.maintain_row(dir, key, record));
            }
            while let Some(result) = work.next().await {
                if !matches!(result, Ok(()) | Err(Error::Conflict)) {
                    self.stats.sweep_errors.fetch_add(1, Ordering::Relaxed);
                    log::warn!("SQS queue maintenance deferred");
                }
            }
        }
        Ok(())
    }
    pub(crate) async fn sweep(&self) -> Result<()> {
        let mut start = self.prefix.clone();
        loop {
            let range = Scan::Range {
                namespace: keys::DIRECTORY,
                start: start.into(),
                end: keys::successor(&self.prefix),
            };
            let Some((k, _)) = self.scan(range, 1).await?.pop() else {
                self.stats
                    .sweep_finished_ms
                    .store(self.now()?, Ordering::Relaxed);
                return Ok(());
            };
            start = k.partition.key.to_vec();
            start.push(0);
            if k.partition.key.len() != self.prefix.len() + 12 {
                continue;
            }
            let dir = Group {
                table: self.table,
                partition: k.partition,
            };
            if !matches!(
                timeout(Duration::from_secs(12), self.sweep_scope(&dir)).await,
                Ok(Ok(()))
            ) {
                self.stats.sweep_errors.fetch_add(1, Ordering::Relaxed);
                log::warn!("SQS maintenance for one account deferred");
            }
            sleep(Duration::from_millis(
                1 + Uuid::new_v4().as_u128() as u64 % 5,
            ))
            .await;
        }
    }
}
