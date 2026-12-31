use std::collections::BTreeSet;
use std::result;

use serde::{Deserialize, Deserializer, Serialize, de};
use serde_json::Value;

use super::settings::{Strings, valid_queue_name};
use crate::{Error, Result};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Redrive {
    pub dead_letter_target_arn: String,
    #[serde(default = "default_count", deserialize_with = "receive_count")]
    pub max_receive_count: u64,
}
fn default_count() -> u64 {
    10
}
fn receive_count<'de, D: Deserializer<'de>>(d: D) -> result::Result<u64, D::Error> {
    let value = Value::deserialize(d)?;
    match value {
        Value::Number(n) => n.as_u64(),
        Value::String(s) if s.bytes().all(|b| b.is_ascii_digit()) => s.parse().ok(),
        _ => None,
    }
    .filter(|n| (1..=1000).contains(n))
    .ok_or_else(|| de::Error::custom("invalid maxReceiveCount"))
}

#[derive(Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Permission {
    #[default]
    AllowAll,
    DenyAll,
    ByQueue,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Allow {
    #[serde(default)]
    redrive_permission: Permission,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    source_queue_arns: Vec<String>,
}
impl Allow {
    pub(super) fn permits(&self, source: &str) -> bool {
        match self.redrive_permission {
            Permission::AllowAll => true,
            Permission::DenyAll => false,
            Permission::ByQueue => self.source_queue_arns.iter().any(|s| s == source),
        }
    }
}
fn parse<T: de::DeserializeOwned>(text: &str) -> Result<Option<T>> {
    if text.is_empty() {
        return Ok(None);
    }
    if text.len() > 8192 || !text.trim_start().starts_with('{') {
        return Err(Error::InvalidAttributeValue);
    }
    serde_json::from_str(text)
        .map(Some)
        .map_err(|_| Error::InvalidAttributeValue)
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Policies {
    pub route: Option<Redrive>,
    pub allow: Option<Allow>,
}
impl Policies {
    pub(crate) fn changed(attrs: &Strings) -> bool {
        attrs.contains_key("RedrivePolicy") || attrs.contains_key("RedriveAllowPolicy")
    }
    pub(crate) fn apply(&mut self, attrs: &Strings) -> Result<()> {
        if let Some(text) = attrs.get("RedrivePolicy") {
            self.route = parse(text)?;
        }
        if let Some(text) = attrs.get("RedriveAllowPolicy") {
            self.allow = parse(text)?;
            if let Some(a) = &mut self.allow {
                let sources = &mut a.source_queue_arns;
                if a.redrive_permission == Permission::ByQueue {
                    if !(1..=10).contains(&sources.len())
                        || sources.iter().collect::<BTreeSet<_>>().len() != sources.len()
                    {
                        return Err(Error::InvalidAttributeValue);
                    }
                    sources.sort();
                } else if serde_json::from_str::<Value>(text)
                    .map_err(|_| Error::InvalidAttributeValue)?
                    .get("sourceQueueArns")
                    .is_some()
                {
                    return Err(Error::InvalidAttributeValue);
                }
            }
        }
        Ok(())
    }
    pub(crate) fn validate(
        &self,
        prefix: &str,
        name: &str,
        authorized: impl Fn(&str, bool) -> bool,
    ) -> Result<()> {
        let target = self.route.iter().map(|r| (&r.dead_letter_target_arn, true));
        let sources = self
            .allow
            .iter()
            .flat_map(|a| a.source_queue_arns.iter().map(|s| (s, false)));
        for (arn, is_target) in target.chain(sources) {
            let peer = arn
                .strip_prefix(prefix)
                .filter(|n| {
                    valid_queue_name(n)
                        && *n != name
                        && n.ends_with(".fifo") == name.ends_with(".fifo")
                })
                .ok_or(Error::InvalidAttributeValue)?;
            if !authorized(peer, is_target) {
                return Err(Error::AccessDenied);
            }
        }
        Ok(())
    }
    pub(super) fn attributes(&self, all: &mut Value) -> Result<()> {
        if let Some(route) = &self.route {
            all["RedrivePolicy"] =
                Value::String(serde_json::to_string(route).map_err(|_| Error::InternalFailure)?);
        }
        if let Some(allow) = &self.allow {
            all["RedriveAllowPolicy"] =
                Value::String(serde_json::to_string(allow).map_err(|_| Error::InternalFailure)?);
        }
        Ok(())
    }
}
