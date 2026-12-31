use std::collections::BTreeMap;

use serde_json::{Map, Value};

use super::MAX_FIELDS;
use crate::{Error, Result};

const INVALID: Error = Error::InvalidParameterValue;
type Fields = BTreeMap<String, String>;
type Rows = BTreeMap<usize, Fields>;

// Form decoding must not silently replace malformed UTF-8 or preserve bad escapes.
fn unescape(raw: &str) -> Result<String> {
    let mut bytes = raw.bytes();
    let mut decoded = Vec::with_capacity(raw.len());
    while let Some(byte) = bytes.next() {
        decoded.push(match byte {
            b'+' => b' ',
            b'%' => {
                let mut digit = || {
                    bytes
                        .next()
                        .and_then(|b| char::from(b).to_digit(16))
                        .ok_or(INVALID)
                };
                (digit()? * 16 + digit()?) as u8
            }
            _ => byte,
        });
    }
    String::from_utf8(decoded).map_err(|_| INVALID)
}

pub(super) fn decode(body: &[u8]) -> Result<(String, Value)> {
    let form = str::from_utf8(body).map_err(|_| INVALID)?;
    let mut fields = Fields::new();
    for pair in form.split('&').filter(|pair| !pair.is_empty()) {
        let (name, value) = pair.split_once('=').ok_or(INVALID)?;
        if fields.len() >= MAX_FIELDS || name.len() > 3 * 128 {
            return Err(INVALID);
        }
        let name = unescape(name)?;
        if name.is_empty() || name.len() > 128 || fields.insert(name, unescape(value)?).is_some() {
            return Err(INVALID);
        }
    }
    let action = fields.remove("Action").ok_or(Error::MissingParameter)?;
    if fields
        .remove("Version")
        .is_some_and(|version| version != "2012-11-05")
    {
        return Err(INVALID);
    }
    let params = structure(fields, &action)?;
    Ok((action, params))
}

fn scalar(name: &str, value: String) -> Result<Value> {
    match name {
        "DelaySeconds"
        | "MaxResults"
        | "MaxNumberOfMessages"
        | "VisibilityTimeout"
        | "WaitTimeSeconds"
        | "MaxNumberOfMessagesPerSecond" => {
            value.parse::<i32>().map(Value::from).map_err(|_| INVALID)
        }
        // Empty lists are serialized under the original, unflattened name.
        "Entries"
        | "AttributeNames"
        | "MessageAttributeNames"
        | "MessageSystemAttributeNames"
        | "TagKeys"
        | "AWSAccountIds"
        | "Actions"
            if value.is_empty() =>
        {
            Ok(Value::Array(Vec::new()))
        }
        _ => Ok(Value::String(value)),
    }
}

// Group by index instead of resizing a Vec to a client-controlled length. Only
// batch entries can contain another structure, never a nested batch.
fn structure(fields: Fields, action: &str) -> Result<Value> {
    let mut object = Map::new();
    let mut groups = BTreeMap::<String, Rows>::new();
    for (key, value) in fields {
        let Some((name, path)) = key.split_once('.') else {
            let value = scalar(&key, value)?;
            object.insert(key, value);
            continue;
        };
        let (index, field) = match path.split_once('.') {
            Some((_, "")) => return Err(INVALID),
            Some(pair) => pair,
            None => (path, ""),
        };
        if index.starts_with('0') || !index.bytes().all(|b| b.is_ascii_digit()) {
            return Err(INVALID);
        }
        let index = index.parse::<usize>().map_err(|_| INVALID)?;
        if index > 1024 {
            return Err(INVALID);
        }
        let rows = groups.entry(name.to_owned()).or_default();
        rows.entry(index)
            .or_default()
            .insert(field.to_owned(), value);
    }
    for (name, rows) in groups {
        if rows.last_key_value().map(|(index, _)| *index) != Some(rows.len()) {
            return Err(INVALID);
        }
        let (key, value) = match name.as_str() {
            "Attribute" => ("Attributes", map(rows, "Name", false)?),
            "Tag" => (
                if action == "CreateQueue" {
                    "tags"
                } else {
                    "Tags"
                },
                map(rows, "Key", false)?,
            ),
            "MessageAttribute" => ("MessageAttributes", map(rows, "Name", true)?),
            "MessageSystemAttribute" => ("MessageSystemAttributes", map(rows, "Name", true)?),
            "AttributeName" => ("AttributeNames", list(rows)?),
            "MessageAttributeName" => ("MessageAttributeNames", list(rows)?),
            "MessageSystemAttributeName" => ("MessageSystemAttributeNames", list(rows)?),
            "TagKey" => ("TagKeys", list(rows)?),
            "AWSAccountId" => ("AWSAccountIds", list(rows)?),
            "ActionName" => ("Actions", list(rows)?),
            "SendMessageBatchRequestEntry"
            | "DeleteMessageBatchRequestEntry"
            | "ChangeMessageVisibilityBatchRequestEntry"
                if name.strip_suffix("RequestEntry") == Some(action) =>
            {
                let entries = rows
                    .into_values()
                    .map(|fields| {
                        if fields.contains_key("") {
                            return Err(INVALID);
                        }
                        structure(fields, "")
                    })
                    .collect::<Result<Vec<_>>>()?;
                ("Entries", Value::Array(entries))
            }
            _ => return Err(INVALID),
        };
        if object.insert(key.to_owned(), value).is_some() {
            return Err(INVALID);
        }
    }
    Ok(Value::Object(object))
}

fn list(rows: Rows) -> Result<Value> {
    let mut list = Vec::with_capacity(rows.len());
    for mut row in rows.into_values() {
        if row.len() != 1 {
            return Err(INVALID);
        }
        list.push(Value::String(row.remove("").ok_or(INVALID)?));
    }
    Ok(Value::Array(list))
}

fn map(rows: Rows, key: &str, typed: bool) -> Result<Value> {
    let mut map = Map::new();
    for mut row in rows.into_values() {
        let name = row.remove(key).ok_or(INVALID)?;
        let value = if typed {
            let mut attribute = Map::new();
            for (field, value) in row {
                let field = field.strip_prefix("Value.").ok_or(INVALID)?;
                if !matches!(field, "DataType" | "StringValue" | "BinaryValue") {
                    return Err(INVALID);
                }
                attribute.insert(field.to_owned(), Value::String(value));
            }
            Value::Object(attribute)
        } else {
            if row.len() != 1 {
                return Err(INVALID);
            }
            Value::String(row.remove("Value").ok_or(INVALID)?)
        };
        if map.insert(name, value).is_some() {
            return Err(INVALID);
        }
    }
    Ok(Value::Object(map))
}
