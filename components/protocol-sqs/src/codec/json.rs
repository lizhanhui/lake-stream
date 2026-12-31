use std::fmt;

use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};

use super::MAX_FIELDS;
use crate::{Error, Result as SqsResult};

pub(super) fn decode(body: &[u8]) -> SqsResult<Value> {
    if body.is_empty() {
        return Ok(Value::Object(Map::new()));
    }
    let mut input = serde_json::Deserializer::from_slice(body);
    let mut remaining = MAX_FIELDS;
    let root = Node {
        depth: 0,
        remaining: &mut remaining,
    };
    let value = root
        .deserialize(&mut input)
        .map_err(|_| Error::SerializationException)?;
    if !value.is_object() || input.end().is_err() {
        return Err(Error::SerializationException);
    }
    Ok(value)
}

// serde_json::Value alone silently overwrites duplicate map keys. Bound allocations
// while reading, rather than walking an already materialized untrusted document.
struct Node<'a> {
    depth: u8,
    remaining: &'a mut usize,
}

impl<'de> DeserializeSeed<'de> for Node<'_> {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        if self.depth > 8 || *self.remaining == 0 {
            return Err(de::Error::custom("SQS input exceeds structural limits"));
        }
        *self.remaining -= 1;
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Node<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an SQS JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut values = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if values.contains_key(&key) {
                return Err(de::Error::custom("duplicate SQS field"));
            }
            let child = Node {
                depth: self.depth + 1,
                remaining: self.remaining,
            };
            values.insert(key, map.next_value_seed(child)?);
        }
        Ok(Value::Object(values))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element_seed(Node {
            depth: self.depth + 1,
            remaining: self.remaining,
        })? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::from(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::from(value))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(Value::from(value))
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::from(value))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
}
