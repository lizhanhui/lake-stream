mod json;
mod query;
mod xml;

#[cfg(test)]
mod tests;

use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, Method, Response, Uri};
use serde_json::{Value, json};

use crate::{Error, Result};

const JSON: &str = "application/x-amz-json-1.0";
const FORM: &str = "application/x-www-form-urlencoded";
const TARGET: &str = "x-amz-target";
const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
// A full batch has up to 10 * 100 message attributes, each with name, type and value.
const MAX_FIELDS: usize = 8192;

fn media_type(headers: &HeaderMap, expected: &str) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case(expected))
}

// Also used for authentication errors, before parsing the signed body.
pub(crate) fn is_xml(method: &Method, headers: &HeaderMap) -> bool {
    method == Method::GET || media_type(headers, FORM)
}

pub(crate) fn decode(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(String, Value)> {
    let query = uri.query().unwrap_or_default();
    if body.len().saturating_add(query.len()) > MAX_REQUEST_BYTES
        || headers.get_all(CONTENT_TYPE).iter().count() > 1
        || headers.get_all(TARGET).iter().count() > 1
        || (method != Method::GET && !query.is_empty())
    {
        return Err(Error::InvalidParameterValue);
    }
    let (action, params) = if method == Method::POST && media_type(headers, JSON) {
        let action = headers
            .get(TARGET)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("AmazonSQS."))
            .ok_or(Error::InvalidAction)?;
        (action.to_owned(), json::decode(body)?)
    } else {
        if headers.contains_key(TARGET) {
            return Err(Error::InvalidParameterValue);
        }
        let form = media_type(headers, FORM);
        let params = match *method {
            Method::GET if body.is_empty() && (form || !headers.contains_key(CONTENT_TYPE)) => {
                query.as_bytes()
            }
            Method::POST if form => body,
            _ => return Err(Error::InvalidParameterValue),
        };
        query::decode(params)?
    };
    if action.is_empty() || action.len() > 64 || !action.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(Error::InvalidAction);
    }
    Ok((action, params))
}

pub(crate) fn encode(
    xml: bool,
    action: &str,
    request_id: &str,
    result: Result<Value>,
) -> Response<Bytes> {
    let mut response = Response::builder()
        .header(
            CONTENT_TYPE,
            if xml { "text/xml; charset=utf-8" } else { JSON },
        )
        .header("x-amzn-RequestId", request_id);
    let body = match result {
        Ok(value) if xml => xml::success(action, request_id, &value),
        Ok(Value::Null) => String::new(),
        Ok(value) => value.to_string(),
        Err(error) => {
            let status = error.status(xml);
            response = response.status(status);
            let fault = if status >= 500 { "Receiver" } else { "Sender" };
            if xml {
                xml::error(request_id, error, fault)
            } else {
                response =
                    response.header("x-amzn-query-error", format!("{};{fault}", error.legacy()));
                json!({"__type":format!("com.amazonaws.sqs#{}",error.code()),"message":error.message()}).to_string()
            }
        }
    };
    response
        .body(Bytes::from(body))
        .expect("server-generated SQS headers")
}
