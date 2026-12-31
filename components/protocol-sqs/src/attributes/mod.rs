use std::collections::BTreeMap;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use md5::{Digest, Md5};
use serde_json::{Map, Value, json};

use crate::{Error, Result};

#[cfg(test)]
mod tests;

const MAX_USER_ATTRIBUTES: usize = 100;
const MAX_TRACE_BYTES: usize = 1024;
const SYSTEM_SELECTORS: [&str; 2] = ["MessageSystemAttributeNames", "AttributeNames"];

pub(crate) fn valid_id(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|text| {
            (1..=128).contains(&text.len()) && text.bytes().all(|b| b.is_ascii_graphic())
        })
        .ok_or(Error::InvalidParameterValue)
}

/// Decoded size for both the queue limit and the aggregate SendMessageBatch limit.
pub(crate) fn validate(input: &Value, fifo: bool) -> Result<usize> {
    let body = input.get("MessageBody").ok_or(Error::MissingParameter)?;
    let body = body.as_str().ok_or(Error::InvalidParameterValue)?;
    if body.is_empty() || !valid_text(body) {
        return Err(Error::InvalidMessageContents);
    }
    if fifo && input.get("DelaySeconds").is_some()
        || !fifo && input.get("MessageDeduplicationId").is_some()
    {
        return Err(Error::InvalidParameterValue);
    }
    if let Some(id) = input.get("MessageDeduplicationId") {
        valid_id(id)?;
    }
    if let Some(group) = input.get("MessageGroupId") {
        valid_id(group)?;
    } else if fifo {
        return Err(Error::MissingParameter);
    }
    if let Some(system) = input.get("MessageSystemAttributes") {
        let system = system.as_object().ok_or(Error::InvalidParameterValue)?;
        for (name, attr) in system {
            if name != "AWSTraceHeader"
                || attr["DataType"] != "String"
                || !attr["StringValue"].as_str().is_some_and(valid_trace)
            {
                return Err(Error::InvalidParameterValue);
            }
            attribute_size(attr)?;
        }
    }
    let mut size = body.len();
    if let Some(attributes) = input.get("MessageAttributes") {
        let attributes = attributes.as_object().ok_or(Error::InvalidParameterValue)?;
        if attributes.len() > MAX_USER_ATTRIBUTES {
            return Err(Error::InvalidParameterValue);
        }
        for (name, attr) in attributes {
            if !valid_name(name) {
                return Err(Error::InvalidParameterValue);
            }
            size += name.len() + attribute_size(attr)?;
        }
    }
    Ok(size)
}

fn valid_text(text: &str) -> bool {
    text.chars().all(|c| matches!(c, '\t' | '\n' | '\r' | ' '..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..))
}

fn valid_name(name: &str) -> bool {
    (1..=256).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        && !name.starts_with('.')
        && !name.ends_with('.')
        && !name.contains("..")
        && !name.split_once('.').is_some_and(|(prefix, _)| {
            prefix.eq_ignore_ascii_case("aws") || prefix.eq_ignore_ascii_case("amazon")
        })
}

fn attribute_size(attr: &Value) -> Result<usize> {
    // Exactly DataType and its corresponding scalar. Lists are reserved by SQS.
    if !attr.as_object().is_some_and(|a| a.len() == 2) {
        return Err(Error::InvalidParameterValue);
    }
    let ty = attr["DataType"]
        .as_str()
        .ok_or(Error::InvalidParameterValue)?;
    if ty.chars().count() > 256 || !valid_text(ty) || ty.ends_with('.') {
        return Err(Error::InvalidParameterValue);
    }
    let kind = ty.split('.').next().unwrap();
    let bytes = match kind {
        "String" | "Number" => {
            let text = attr["StringValue"]
                .as_str()
                .ok_or(Error::InvalidParameterValue)?;
            if text.is_empty() || !valid_text(text) || (kind == "Number" && decimal(text).is_none())
            {
                return Err(Error::InvalidParameterValue);
            }
            text.len()
        }
        "Binary" => {
            let text = attr["BinaryValue"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or(Error::InvalidParameterValue)?;
            STANDARD
                .decode(text)
                .map_err(|_| Error::InvalidParameterValue)?
                .len()
        }
        _ => return Err(Error::InvalidParameterValue),
    };
    Ok(ty.len() + bytes)
}

/// Normalize only for delivery. The send checksum covers the original decimal spelling.
fn decimal(raw: &str) -> Option<String> {
    let unsigned = raw.strip_prefix(['-', '+']).unwrap_or(raw);
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (integer.is_empty() && fraction.is_empty())
        || !integer
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let digits = [integer, fraction].concat();
    let nonzero = digits.trim_start_matches('0');
    if nonzero.is_empty() {
        return Some("0".into());
    }
    // Decimal-point position relative to the first nonzero digit; 1e126 is inclusive.
    let point = exponent.checked_add(nonzero.len() as i64 - fraction.len() as i64)?;
    let significant = nonzero.trim_end_matches('0');
    if significant.len() > 38
        || !(-127..=127).contains(&point)
        || (point == 127 && significant != "1")
    {
        return None;
    }
    let mut result = String::from(if raw.starts_with('-') { "-" } else { "" });
    if point <= 0 {
        result.push_str("0.");
        result.push_str(&"0".repeat((-point) as usize));
        result.push_str(significant);
    } else if point as usize >= significant.len() {
        result.push_str(significant);
        result.push_str(&"0".repeat(point as usize - significant.len()));
    } else {
        let (left, right) = significant.split_at(point as usize);
        result.push_str(left);
        result.push('.');
        result.push_str(right);
    }
    Some(result)
}

fn valid_trace(header: &str) -> bool {
    if header.len() > MAX_TRACE_BYTES || !header.bytes().all(|b| b.is_ascii_graphic() || b == b' ')
    {
        return false;
    }
    let hex = |s: &str, len| s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit());
    let mut fields = BTreeMap::new();
    for part in header.split(';') {
        let Some((key, value)) = part.trim().split_once('=') else {
            return false;
        };
        if key.is_empty()
            || key.contains(' ')
            || value.is_empty()
            || fields.insert(key, value).is_some()
        {
            return false;
        }
        match key {
            "Root" => {
                let Some((time, id)) = value.strip_prefix("1-").and_then(|v| v.split_once('-'))
                else {
                    return false;
                };
                if !hex(time, 8) || !hex(id, 24) {
                    return false;
                }
            }
            "Parent" if !hex(value, 16) => return false,
            "Sampled" if !matches!(value, "0" | "1" | "?") => return false,
            _ => (),
        }
    }
    fields.contains_key("Root")
}

pub(crate) fn validate_selectors(input: &Value, fifo: bool) -> Result<()> {
    if let Some(id) = input.get("ReceiveRequestAttemptId") {
        if !fifo {
            return Err(Error::InvalidParameterValue);
        }
        valid_id(id)?;
    }
    for key in [
        "MessageAttributeNames",
        "MessageSystemAttributeNames",
        "AttributeNames",
    ] {
        let Some(value) = input.get(key) else {
            continue;
        };
        for selector in value.as_array().ok_or(Error::InvalidParameterValue)? {
            let name = selector.as_str().ok_or(Error::InvalidParameterValue)?;
            let valid = if key == "MessageAttributeNames" {
                name == ".*" || valid_name(name.strip_suffix(".*").unwrap_or(name))
            } else {
                matches!(
                    name,
                    "All"
                        | "SenderId"
                        | "SentTimestamp"
                        | "ApproximateFirstReceiveTimestamp"
                        | "ApproximateReceiveCount"
                        | "AWSTraceHeader"
                        | "MessageGroupId"
                        | "MessageDeduplicationId"
                        | "SequenceNumber"
                        | "DeadLetterQueueSourceArn"
                )
            };
            if !valid {
                return Err(Error::InvalidParameterValue);
            }
        }
    }
    Ok(())
}

fn selectors(value: &Value) -> impl Iterator<Item = &str> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

pub(crate) fn sent(input: &Value) -> Value {
    let mut out = json!({"MD5OfMessageBody": body_checksum(input)});
    for (key, digest) in [
        ("MessageAttributes", "MD5OfMessageAttributes"),
        ("MessageSystemAttributes", "MD5OfMessageSystemAttributes"),
    ] {
        if let Some(attrs) = input[key].as_object().filter(|m| !m.is_empty()) {
            out[digest] = Value::String(checksum(attrs));
        }
    }
    out
}

pub(crate) fn received(input: &Value, send: &Value, mut system: BTreeMap<String, String>) -> Value {
    let mut out = json!({"Body":send["MessageBody"],"MD5OfBody":body_checksum(send)});
    if let Some(group) = send["MessageGroupId"].as_str() {
        system.insert("MessageGroupId".into(), group.into());
    }
    if let Some(trace) = send["MessageSystemAttributes"]["AWSTraceHeader"]["StringValue"].as_str() {
        system.insert("AWSTraceHeader".into(), trace.into());
    }
    system.retain(|name, _| {
        SYSTEM_SELECTORS
            .iter()
            .any(|key| selectors(&input[*key]).any(|s| s == "All" || s == name))
    });
    if !system.is_empty() {
        out["Attributes"] = json!(system);
    }
    let mut selected = Map::new();
    if let Some(attrs) = send["MessageAttributes"].as_object() {
        for (name, attr) in attrs {
            if !selectors(&input["MessageAttributeNames"]).any(|s| {
                matches!(s, "All" | ".*")
                    || s == name
                    || (s.ends_with(".*") && name.starts_with(s.trim_end_matches('*')))
            }) {
                continue;
            }
            let mut value = attr.clone();
            if let Some(ty) = attr["DataType"].as_str()
                && (ty == "Number" || ty.starts_with("Number."))
            {
                let text = attr["StringValue"].as_str().expect("validated Number");
                value["StringValue"] = Value::String(decimal(text).expect("validated decimal"));
            }
            selected.insert(name.clone(), value);
        }
    }
    if !selected.is_empty() {
        out["MD5OfMessageAttributes"] = Value::String(checksum(&selected));
        out["MessageAttributes"] = Value::Object(selected);
    }
    out
}

fn body_checksum(send: &Value) -> String {
    let body = send["MessageBody"].as_str().expect("validated body");
    hex(Md5::digest(body.as_bytes()).into())
}

fn hex(bytes: [u8; 16]) -> String {
    format!("{:032x}", u128::from_be_bytes(bytes))
}

// SQS wire compatibility: independent of JSON object order and base64 encoding.
fn checksum(attrs: &Map<String, Value>) -> String {
    fn field(md5: &mut Md5, bytes: &[u8]) {
        md5.update((bytes.len() as u32).to_be_bytes());
        md5.update(bytes);
    }
    let mut md5 = Md5::new();
    let ordered: BTreeMap<_, _> = attrs.iter().collect();
    for (name, attr) in ordered {
        field(&mut md5, name.as_bytes());
        let ty = attr["DataType"].as_str().expect("validated type");
        field(&mut md5, ty.as_bytes());
        if let Some(text) = attr["StringValue"].as_str() {
            md5.update([1]);
            field(&mut md5, text.as_bytes());
        } else {
            let encoded = attr["BinaryValue"].as_str().expect("validated binary");
            let bytes = STANDARD.decode(encoded).expect("validated base64");
            md5.update([2]);
            field(&mut md5, &bytes);
        }
    }
    hex(md5.finalize().into())
}
