use std::fmt::Write;

use quick_xml::escape::escape;
use serde_json::Value;

use crate::Error;

const NAMESPACE: &str = "http://queue.amazonaws.com/doc/2012-11-05/";
const SEND_FIELDS: &[&str] = &[
    "MD5OfMessageBody",
    "MD5OfMessageAttributes",
    "MD5OfMessageSystemAttributes",
    "MessageId",
    "SequenceNumber",
];

pub(super) fn error(request_id: &str, error: Error, fault: &str) -> String {
    format!(
        "<ErrorResponse><Error><Type>{fault}</Type><Code>{}</Code><Message>{}</Message></Error><RequestId>{}</RequestId></ErrorResponse>",
        error.legacy(),
        escape(error.message()),
        escape(request_id),
    )
}

pub(super) fn success(action: &str, request_id: &str, result: &Value) -> String {
    let mut out = format!(r#"<{action}Response xmlns="{NAMESPACE}">"#);
    if !result.is_null() {
        write!(out, "<{action}Result>").unwrap();
        write_result(&mut out, action, result);
        write!(out, "</{action}Result>").unwrap();
    }
    write!(
        out,
        "<ResponseMetadata><RequestId>{}</RequestId></ResponseMetadata></{action}Response>",
        escape(request_id)
    )
    .unwrap();
    out
}

// Only modeled tags (never map keys) are element names. Query collections are
// flattened, so result members cannot be derived by mirroring the JSON tree.
fn write_result(out: &mut String, action: &str, result: &Value) {
    match action {
        "CreateQueue" | "GetQueueUrl" => fields(out, result, &["QueueUrl"]),
        "ListQueues" | "ListDeadLetterSourceQueues" => {
            let key = if action == "ListQueues" {
                "QueueUrls"
            } else {
                "queueUrls"
            };
            for url in items(result, key) {
                element(out, "QueueUrl", url);
            }
            fields(out, result, &["NextToken"]);
        }
        "GetQueueAttributes" => map(out, &result["Attributes"], "Attribute", "Name"),
        "ListQueueTags" => map(out, &result["Tags"], "Tag", "Key"),
        "SendMessage" => fields(out, result, SEND_FIELDS),
        "ReceiveMessage" => {
            for message in items(result, "Messages") {
                out.push_str("<Message>");
                fields(
                    out,
                    message,
                    &["MessageId", "ReceiptHandle", "MD5OfBody", "Body"],
                );
                map(out, &message["Attributes"], "Attribute", "Name");
                fields(out, message, &["MD5OfMessageAttributes"]);
                map(
                    out,
                    &message["MessageAttributes"],
                    "MessageAttribute",
                    "Name",
                );
                out.push_str("</Message>");
            }
        }
        "SendMessageBatch" | "ChangeMessageVisibilityBatch" | "DeleteMessageBatch" => {
            for entry in items(result, "Successful") {
                write!(out, "<{action}ResultEntry>").unwrap();
                fields(out, entry, &["Id"]);
                if action == "SendMessageBatch" {
                    fields(
                        out,
                        entry,
                        &[
                            "MessageId",
                            "MD5OfMessageBody",
                            "MD5OfMessageAttributes",
                            "MD5OfMessageSystemAttributes",
                            "SequenceNumber",
                        ],
                    );
                }
                write!(out, "</{action}ResultEntry>").unwrap();
            }
            for entry in items(result, "Failed") {
                out.push_str("<BatchResultErrorEntry>");
                fields(out, entry, &["Id", "SenderFault", "Code", "Message"]);
                out.push_str("</BatchResultErrorEntry>");
            }
        }
        "StartMessageMoveTask" => fields(out, result, &["TaskHandle"]),
        "CancelMessageMoveTask" => fields(out, result, &["ApproximateNumberOfMessagesMoved"]),
        "ListMessageMoveTasks" => {
            for entry in items(result, "Results") {
                out.push_str("<ListMessageMoveTasksResultEntry>");
                fields(
                    out,
                    entry,
                    &[
                        "TaskHandle",
                        "Status",
                        "SourceArn",
                        "DestinationArn",
                        "MaxNumberOfMessagesPerSecond",
                        "ApproximateNumberOfMessagesMoved",
                        "ApproximateNumberOfMessagesToMove",
                        "FailureReason",
                        "StartedTimestamp",
                    ],
                );
                out.push_str("</ListMessageMoveTasksResultEntry>");
            }
        }
        _ => {}
    }
}

fn items<'a>(value: &'a Value, key: &str) -> &'a [Value] {
    value[key].as_array().map(Vec::as_slice).unwrap_or_default()
}

fn map(out: &mut String, value: &Value, tag: &str, key: &str) {
    let Some(map) = value.as_object() else {
        return;
    };
    for (name, value) in map {
        write!(out, "<{tag}><{key}>{}</{key}>", escape(name.as_str())).unwrap();
        if tag == "MessageAttribute" {
            out.push_str("<Value>");
            fields(out, value, &["StringValue", "BinaryValue", "DataType"]);
            out.push_str("</Value>");
        } else {
            element(out, "Value", value);
        }
        write!(out, "</{tag}>").unwrap();
    }
}

fn fields(out: &mut String, value: &Value, keys: &[&str]) {
    for key in keys {
        element(out, key, &value[*key]);
    }
}

fn element(out: &mut String, tag: &str, value: &Value) {
    match value {
        Value::String(text) => write!(out, "<{tag}>{}</{tag}>", escape(text.as_str())).unwrap(),
        Value::Bool(_) | Value::Number(_) => write!(out, "<{tag}>{value}</{tag}>").unwrap(),
        _ => {}
    }
}
