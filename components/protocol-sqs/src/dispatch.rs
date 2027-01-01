use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::Duration;

use http::{HeaderMap, Method, Uri};
use serde_json::{Value, json};
use tokio::sync::{SemaphorePermit, watch};
use tokio::time::{Instant, sleep_until, timeout};

use crate::auth::Identity;
use crate::forward::is_forwardable_action;
use crate::queue::settings::{self, valid_name, valid_queue_name};
use crate::queue::{Policies, Prefetched, Queue, Spec};
use crate::{Error, Result, SqsContext, attributes, codec, now_ms, server};

tokio::task_local! {
    pub(crate) static ADMISSION:(watch::Receiver<bool>,u64);
}

// Recheck health and credential expiry before each write, including after payload I/O.
pub(crate) fn check_admission() -> Result<()> {
    ADMISSION
        .try_with(|(health, expires)| {
            if !*health.borrow() {
                Err(Error::ServiceUnavailable)
            } else if now_ms() >= *expires {
                Err(Error::AccessDenied)
            } else {
                Ok(())
            }
        })
        .unwrap_or(Ok(()))
}

fn members(action: &str) -> Result<&'static [&'static str]> {
    match action {
        "CreateQueue" => Ok(&["QueueName", "Attributes", "tags"]),
        "GetQueueUrl" => Ok(&["QueueName", "QueueOwnerAWSAccountId"]),
        "ListQueues" => Ok(&["QueueNamePrefix", "MaxResults", "NextToken"]),
        "DeleteQueue" | "PurgeQueue" | "ListQueueTags" => Ok(&["QueueUrl"]),
        "GetQueueAttributes" => Ok(&["QueueUrl", "AttributeNames"]),
        "SetQueueAttributes" => Ok(&["QueueUrl", "Attributes"]),
        "TagQueue" => Ok(&["QueueUrl", "Tags"]),
        "UntagQueue" => Ok(&["QueueUrl", "TagKeys"]),
        "SendMessage" => Ok(&[
            "QueueUrl",
            "MessageBody",
            "DelaySeconds",
            "MessageAttributes",
            "MessageSystemAttributes",
            "MessageGroupId",
            "MessageDeduplicationId",
        ]),
        "ReceiveMessage" => Ok(&[
            "QueueUrl",
            "AttributeNames",
            "MessageSystemAttributeNames",
            "MessageAttributeNames",
            "MaxNumberOfMessages",
            "VisibilityTimeout",
            "WaitTimeSeconds",
            "ReceiveRequestAttemptId",
        ]),
        "DeleteMessage" => Ok(&["QueueUrl", "ReceiptHandle"]),
        "ChangeMessageVisibility" => Ok(&["QueueUrl", "ReceiptHandle", "VisibilityTimeout"]),
        "SendMessageBatch" | "ChangeMessageVisibilityBatch" | "DeleteMessageBatch" => {
            Ok(&["QueueUrl", "Entries"])
        }
        "ListDeadLetterSourceQueues" => Ok(&["QueueUrl", "MaxResults", "NextToken"]),
        "StartMessageMoveTask"
        | "ListMessageMoveTasks"
        | "CancelMessageMoveTask"
        | "AddPermission"
        | "RemovePermission" => Err(Error::UnsupportedOperation),
        _ => Err(Error::InvalidAction),
    }
}
fn shape(action: &str, input: &Value, entry: bool) -> Result<()> {
    let allowed = members(action)?;
    for key in input
        .as_object()
        .ok_or(Error::InvalidParameterValue)?
        .keys()
    {
        if entry && key == "Id" {
            continue;
        }
        if !allowed.contains(&key.as_str()) || entry && key == "QueueUrl" {
            return Err(Error::InvalidParameterValue);
        }
    }
    Ok(())
}
fn string<'a>(input: &'a Value, key: &str) -> Result<&'a str> {
    input
        .get(key)
        .ok_or(Error::MissingParameter)?
        .as_str()
        .ok_or(Error::InvalidParameterValue)
}
pub(crate) fn number(input: &Value, key: &str, min: u64, max: u64) -> Result<Option<u64>> {
    input
        .get(key)
        .map(|n| {
            n.as_u64()
                .filter(|n| (min..=max).contains(n))
                .ok_or(Error::InvalidParameterValue)
        })
        .transpose()
}
fn address<'a>(
    origin: &str,
    account: &str,
    path: &'a str,
    input: &'a Value,
    xml: bool,
) -> Result<&'a str> {
    let url = match input.get("QueueUrl") {
        Some(value) => value
            .as_str()
            .and_then(|s| s.strip_prefix(origin))
            .filter(|s| s.starts_with('/'))
            .ok_or(Error::InvalidAddress)?,
        None if xml && path != "/" => path,
        _ => return Err(Error::MissingParameter),
    };
    let normalized = url.strip_suffix('/').unwrap_or(url);
    if path != "/" && path.strip_suffix('/').unwrap_or(path) != normalized {
        return Err(Error::InvalidAddress);
    }
    let (owner, name) = normalized
        .strip_prefix('/')
        .and_then(|s| s.split_once('/'))
        .ok_or(Error::InvalidAddress)?;
    if owner != account {
        return Err(Error::AccessDenied);
    }
    Ok(name)
}

impl SqsContext {
    fn active<'a>(
        &'a self,
        id: &'a Identity,
    ) -> Result<(SemaphorePermit<'a>, SemaphorePermit<'a>)> {
        check_admission()?;
        let local = id
            .limits
            .active
            .try_acquire()
            .map_err(|_| Error::RequestThrottled)?;
        let global = self
            .active
            .try_acquire()
            .map_err(|_| Error::RequestThrottled)?;
        Ok((local, global))
    }
    pub(crate) async fn handle(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
        action: &mut String,
    ) -> Result<Value> {
        let identity = self.auth.verify(method, uri, headers, body, now_ms())?;
        let bytes = body.len() * 2 + uri.path_and_query().map_or(0, |path| path.as_str().len());
        let _input = identity
            .limits
            .inbound
            .try_acquire_many(bytes as u32)
            .map_err(|_| Error::RequestThrottled)?;
        server::account_response(identity.limits.outbound.clone())?;
        let xml = codec::is_xml(method, headers);
        if xml && !self.config.enable_query {
            return Err(Error::UnsupportedOperation);
        }
        let (name, input) = codec::decode(method, uri, headers, body)?;
        let model = members(&name);
        if model != Err(Error::InvalidAction) {
            *action = name;
        }
        model?;
        shape(action, &input, false)?;
        let request = self.dispatch(identity, uri.path(), xml, action, &input);
        let scope = (self.health.subscribe(), identity.expires_at_ms);
        timeout(Duration::from_secs(30), ADMISSION.scope(scope, request))
            .await
            .map_err(|_| Error::ServiceUnavailable)?
    }
    async fn dispatch(
        &self,
        id: &Identity,
        path: &str,
        xml: bool,
        action: &str,
        input: &Value,
    ) -> Result<Value> {
        if action == "ListDeadLetterSourceQueues" && !self.config.enable_dlq {
            return Err(Error::UnsupportedOperation);
        }
        let account = &id.account;
        let region = &self.config.region;
        let origin = &self.config.origin;
        let allows = |action: &str, queue: Option<&str>| {
            id.allows(self.provider.as_ref(), region, action, queue)
        };
        let url = |name: &str| format!("{origin}/{account}/{name}");
        let named = matches!(action, "GetQueueUrl" | "CreateQueue");
        if (named || action == "ListQueues") && path != "/" {
            return Err(Error::InvalidAddress);
        }
        if action == "ListQueues" {
            if !allows(action, None) {
                return Err(Error::AccessDenied);
            }
            server::authorized_scope(&format!("arn:aws:sqs:{region}:{account}:*"));
            let prefix = input
                .get("QueueNamePrefix")
                .map(|_| string(input, "QueueNamePrefix"))
                .transpose()?
                .unwrap_or("");
            if !prefix.is_empty()
                && !valid_name(prefix)
                && !(self.config.enable_fifo
                    && prefix.len() <= 80
                    && prefix.split_once('.').is_some_and(|(base, suffix)| {
                        valid_name(base) && "fifo".starts_with(suffix)
                    }))
            {
                return Err(Error::InvalidParameterValue);
            }
            let max = number(input, "MaxResults", 1, 1000)?.map(|v| v as usize);
            let token = input
                .get("NextToken")
                .map(|_| string(input, "NextToken"))
                .transpose()?;
            let _permit = self.active(id)?;
            let (names, next) = self
                .store
                .list(account, &id.principal, prefix, max, token, |name| {
                    (self.config.enable_fifo || !name.ends_with(".fifo"))
                        && allows(action, Some(name))
                })
                .await?;
            let mut response = json!({"QueueUrls":names.iter().map(|s|url(s)).collect::<Vec<_>>()});
            if let Some(next) = next {
                response["NextToken"] = json!(next)
            }
            return Ok(response);
        }
        let name = if named {
            string(input, "QueueName")?
        } else {
            address(origin, account, path, input, xml)?
        };
        let fifo = name.ends_with(".fifo");
        if fifo && !self.config.enable_fifo {
            return Err(Error::UnsupportedOperation);
        }
        if !valid_queue_name(name) {
            return Err(Error::InvalidParameterValue);
        }
        if input
            .get("QueueOwnerAWSAccountId")
            .is_some_and(|owner| owner != account)
            || !allows(action, Some(name))
            || input.get("tags").is_some() && !allows("TagQueue", Some(name))
        {
            return Err(Error::AccessDenied);
        }
        let arn = format!("arn:aws:sqs:{region}:{account}:{name}");
        server::authorized_scope(&arn);
        // Owner-broker queue affinity: forward queue-scoped data-plane actions single-hop
        // BEFORE acquiring local `self.active(id)` so storage admission is never double-counted.
        if is_forwardable_action(action)
            && let Some(forwarded_res) = self
                .try_forward_to_owner(
                    account,
                    &id.principal,
                    name,
                    action,
                    xml,
                    input,
                    id.expires_at_ms,
                )
                .await
        {
            return forwarded_res;
        }
        let permit = self.active(id)?;
        if matches!(action, "CreateQueue" | "SetQueueAttributes")
            && let Some(attrs) = input.get("Attributes")
            && (attrs.get("RedrivePolicy").is_some() || attrs.get("RedriveAllowPolicy").is_some())
        {
            if !self.config.enable_dlq {
                return Err(Error::UnsupportedOperation);
            }
            let mut policies = Policies::default();
            policies.apply(&settings::strings(input, "Attributes")?)?;
            policies.validate(
                &format!("arn:aws:sqs:{region}:{account}:"),
                name,
                |peer, target| {
                    allows(
                        if target {
                            "SendMessage"
                        } else {
                            "GetQueueAttributes"
                        },
                        Some(peer),
                    )
                },
            )?;
        }
        if action == "CreateQueue" {
            let mut attrs = if input.get("Attributes").is_some() {
                settings::strings(input, "Attributes")?
            } else {
                settings::Strings::new()
            };
            let requested = attrs.remove("FifoQueue");
            if fifo && requested.as_deref() != Some("true") || !fifo && requested.is_some() {
                return Err(Error::InvalidAttributeValue);
            }
            let mut spec = Spec {
                fifo,
                ..Spec::default()
            };
            spec.apply(&attrs)?;
            if input.get("tags").is_some() {
                spec.tag(settings::strings(input, "tags")?)?
            }
            self.store.create(account, name, spec).await?;
            return Ok(json!({"QueueUrl":url(name)}));
        }
        let (q, prefetched) = self.store.resolve_hot(account, name).await?;
        match action {
            "ListDeadLetterSourceQueues" => {
                let max = number(input, "MaxResults", 1, 1000)?.map(|n| n as usize);
                let token = input
                    .get("NextToken")
                    .map(|_| string(input, "NextToken"))
                    .transpose()?;
                let (names, next) = self
                    .store
                    .sources(&q, &id.principal, max, token, |s| allows(action, Some(s)))
                    .await?;
                let mut result =
                    json!({"queueUrls":names.iter().map(|s|url(s)).collect::<Vec<_>>()});
                if let Some(next) = next {
                    result["NextToken"] = json!(next)
                }
                return Ok(result);
            }
            "GetQueueUrl" => return Ok(json!({"QueueUrl":url(name)})),
            "DeleteQueue" => self.store.delete_queue(&q).await?,
            "GetQueueAttributes" => return self.store.attributes(&q, input, &arn).await,
            "SetQueueAttributes" | "TagQueue" | "UntagQueue" => {
                self.store.update(&q, action, input).await?
            }
            "ListQueueTags" => return Ok(json!({"Tags":prefetched.guard.value.spec.tags})),
            "PurgeQueue" => self.store.purge(&q).await?,
            "ReceiveMessage" => {
                drop(permit);
                return self.receive(&q, prefetched, input, id, xml).await;
            }
            _ if action.ends_with("Batch") => {
                return self
                    .batch(
                        &q,
                        prefetched,
                        &action[..action.len() - 5],
                        input,
                        &id.principal,
                    )
                    .await;
            }
            _ => {
                return self
                    .message(&q, Some(prefetched), action, input, &id.principal)
                    .await;
            }
        }
        Ok(Value::Null)
    }
    async fn receive(
        &self,
        q: &Queue,
        initial: Prefetched,
        input: &Value,
        id: &Identity,
        xml: bool,
    ) -> Result<Value> {
        attributes::validate_selectors(input, q.fifo())?;
        let max = number(input, "MaxNumberOfMessages", 1, 10)?.unwrap_or(1) as usize;
        let wait =
            number(input, "WaitTimeSeconds", 0, 20)?.unwrap_or(initial.guard.value.spec.wait);
        let visibility = number(input, "VisibilityTimeout", 0, 43200)?;
        let deadline = Instant::now() + Duration::from_secs(wait);
        let mut poll = self.store.subscribe(q);
        let mut health = self.health.subscribe();
        let mut initial_check = true;
        let mut seed = Some(initial);
        loop {
            // Independent first and final checks: never report a healthy timeout
            // on another caller's cancelled or failed read.
            let now = Instant::now();
            let probe = poll.start_probe(now);
            if initial_check || probe || now >= deadline {
                if !initial_check {
                    if !id.allows(
                        self.provider.as_ref(),
                        &self.config.region,
                        "ReceiveMessage",
                        Some(&q.name),
                    ) {
                        return Err(Error::AccessDenied);
                    }
                    self.store.stats.poll_probes.fetch_add(1, Ordering::Relaxed);
                }
                initial_check = false;
                let _permit = self.active(id)?;
                match self
                    .store
                    .poll_claim_with_prefetch(
                        q,
                        seed.take(),
                        input,
                        max,
                        visibility,
                        now >= deadline,
                        xml,
                    )
                    .await
                {
                    Err(Error::OverLimit) if wait > 0 => {
                        if now >= deadline {
                            return Ok(json!({}));
                        }
                    }
                    Err(e) => return Err(e),
                    Ok(Some(messages)) if messages.is_empty() => return Ok(json!({})),
                    Ok(Some(messages)) => return Ok(json!({"Messages":messages})),
                    Ok(None) => (),
                }
            }
            let _account_park = id
                .limits
                .parked
                .try_acquire()
                .map_err(|_| Error::RequestThrottled)?;
            let _park = self
                .parked
                .try_acquire()
                .map_err(|_| Error::RequestThrottled)?;
            let wake = deadline.min(poll.next_probe());
            tokio::select! {
                _ = self.shutdown.cancelled() => return Err(Error::ServiceUnavailable),
                _ = health.changed() => return Err(Error::ServiceUnavailable),
                _ = poll.changes.changed() => {
                    self.store.stats.notifications.fetch_add(1, Ordering::Relaxed);
                }
                _ = sleep_until(wake) => (),
            }
        }
    }
    pub(crate) async fn message(
        &self,
        q: &Queue,
        prefetched: Option<Prefetched>,
        action: &str,
        input: &Value,
        principal: &str,
    ) -> Result<Value> {
        match action {
            "SendMessage" => {
                return self
                    .store
                    .send_with_prefetch(q, prefetched, input, principal)
                    .await;
            }
            "DeleteMessage" => {
                self.store
                    .ack_with_prefetch(q, prefetched, string(input, "ReceiptHandle")?, None)
                    .await?
            }
            "ChangeMessageVisibility" => {
                let t =
                    number(input, "VisibilityTimeout", 0, 43200)?.ok_or(Error::MissingParameter)?;
                self.store
                    .ack_with_prefetch(q, prefetched, string(input, "ReceiptHandle")?, Some(t))
                    .await?
            }
            _ => return Err(Error::InvalidAction),
        }
        Ok(Value::Null)
    }
    pub(crate) async fn batch(
        &self,
        q: &Queue,
        prefetched: Prefetched,
        action: &str,
        input: &Value,
        principal: &str,
    ) -> Result<Value> {
        let entries = input["Entries"]
            .as_array()
            .ok_or(Error::EmptyBatchRequest)?;
        if entries.is_empty() {
            return Err(Error::EmptyBatchRequest);
        }
        if entries.len() > 10 {
            return Err(Error::TooManyEntriesInBatchRequest);
        }
        let mut ids = HashSet::new();
        let mut bytes = 0;
        let mut send_sizes = Vec::with_capacity(entries.len());
        for entry in entries {
            let key = entry["Id"]
                .as_str()
                .filter(|s| valid_name(s))
                .ok_or(Error::InvalidBatchEntryId)?;
            if !ids.insert(key) {
                return Err(Error::BatchEntryIdsNotDistinct);
            }
            shape(action, entry, true)?;
            if action == "SendMessage" {
                let validated = attributes::validate(entry, q.fifo());
                if let Ok(sz) = validated {
                    bytes += sz;
                }
                send_sizes.push(validated);
            }
        }
        if bytes > 1048576 {
            return Err(Error::BatchRequestTooLong);
        }
        let outcomes: Vec<Result<Value>> = match action {
            "SendMessage" => {
                self.store
                    .send_batch(q, prefetched, entries, &send_sizes, principal)
                    .await
            }
            "DeleteMessage" => {
                let handles: Vec<Result<&str>> = entries
                    .iter()
                    .map(|entry| string(entry, "ReceiptHandle"))
                    .collect();
                self.store.delete_batch(q, prefetched, &handles).await
            }
            _ => {
                let mut out = Vec::with_capacity(entries.len());
                let mut seed = Some(prefetched);
                for entry in entries {
                    out.push(self.message(q, seed.take(), action, entry, principal).await);
                }
                out
            }
        };
        let mut success = Vec::new();
        let mut failed = Vec::new();
        for (entry, outcome) in entries.iter().zip(outcomes) {
            match outcome {
                Ok(mut value) => {
                    value["Id"] = entry["Id"].clone();
                    success.push(value);
                }
                Err(e) => failed.push(json!({
                    "Id": entry["Id"],
                    "Code": e.code(),
                    "Message": e.message(),
                    "SenderFault": e.status(false) < 500
                })),
            }
        }
        Ok(json!({"Successful":success,"Failed":failed}))
    }
}
