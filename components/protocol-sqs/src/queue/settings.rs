use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::policy::Policies;
use crate::{Error, Result};

pub(crate) type Strings = BTreeMap<String, String>;

pub(crate) fn valid_name(name: &str) -> bool {
    (1..=80).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}
pub(crate) fn valid_queue_name(name: &str) -> bool {
    name.len() <= 80 && valid_name(name.strip_suffix(".fifo").unwrap_or(name))
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Spec {
    pub policies: Policies,
    pub fifo: bool,
    pub content_dedup: bool,
    pub visibility: u64,
    pub wait: u64,
    pub delay: u64,
    pub retention: u64,
    pub maximum: usize,
    pub tags: Strings,
}
impl Default for Spec {
    fn default() -> Self {
        Self {
            policies: Policies::default(),
            fifo: false,
            content_dedup: false,
            visibility: 30,
            wait: 0,
            delay: 0,
            retention: 345600,
            maximum: 1048576,
            tags: Strings::new(),
        }
    }
}
impl Spec {
    pub fn apply(&mut self, attrs: &Strings) -> Result<()> {
        self.policies.apply(attrs)?;
        for (k, v) in attrs {
            let number = |min, max| {
                v.parse::<u64>()
                    .ok()
                    .filter(|n| (min..=max).contains(n) && v.bytes().all(|c| c.is_ascii_digit()))
                    .ok_or(Error::InvalidAttributeValue)
            };
            match k.as_str() {
                "VisibilityTimeout" => self.visibility = number(0, 43200)?,
                "ReceiveMessageWaitTimeSeconds" => self.wait = number(0, 20)?,
                "DelaySeconds" => self.delay = number(0, 900)?,
                "MessageRetentionPeriod" => self.retention = number(60, 1209600)?,
                "MaximumMessageSize" => self.maximum = number(1024, 1048576)? as usize,
                "SqsManagedSseEnabled" if v == "false" => (),
                "ContentBasedDeduplication" if self.fifo => {
                    self.content_dedup = v.parse().map_err(|_| Error::InvalidAttributeValue)?;
                }
                "DeduplicationScope" if self.fifo && v == "queue" => (),
                "FifoThroughputLimit" if self.fifo && v == "perQueue" => (),
                "RedrivePolicy" | "RedriveAllowPolicy" => (),
                "Policy"
                | "FifoQueue"
                | "ContentBasedDeduplication"
                | "SqsManagedSseEnabled"
                | "KmsMasterKeyId"
                | "KmsDataKeyReusePeriodSeconds"
                | "DeduplicationScope"
                | "FifoThroughputLimit" => return Err(Error::UnsupportedOperation),
                _ => return Err(Error::InvalidAttributeName),
            }
        }
        Ok(())
    }
    pub fn tag(&mut self, tags: Strings) -> Result<()> {
        for (key, value) in tags {
            validate_tag(&key)?;
            if value.chars().count() > 256 || value.chars().any(char::is_control) {
                return Err(Error::InvalidParameterValue);
            }
            self.tags.insert(key, value);
        }
        if self.tags.len() > 50 {
            return Err(Error::InvalidParameterValue);
        }
        Ok(())
    }
}
fn validate_tag(key: &str) -> Result<()> {
    if key.is_empty()
        || key.chars().count() > 128
        || key.to_ascii_lowercase().starts_with("aws:")
        || key.chars().any(char::is_control)
    {
        return Err(Error::InvalidParameterValue);
    }
    Ok(())
}

pub(crate) fn strings(input: &Value, key: &str) -> Result<Strings> {
    serde_json::from_value(input.get(key).ok_or(Error::MissingParameter)?.clone())
        .map_err(|_| Error::InvalidParameterValue)
}

pub(crate) fn update(spec: &mut Spec, action: &str, input: &Value) -> Result<()> {
    match action {
        "TagQueue" => spec.tag(strings(input, "Tags")?),
        "UntagQueue" => {
            let tags = input["TagKeys"]
                .as_array()
                .ok_or(Error::InvalidParameterValue)?;
            for key in tags {
                let key = key.as_str().ok_or(Error::InvalidParameterValue)?;
                validate_tag(key)?;
                spec.tags.remove(key);
            }
            Ok(())
        }
        "SetQueueAttributes" => spec.apply(&strings(input, "Attributes")?),
        _ => Err(Error::InvalidAction),
    }
}
