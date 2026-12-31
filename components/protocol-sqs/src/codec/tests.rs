use http::header::CONTENT_TYPE;
use http::{HeaderMap, Method, Uri};
use serde_json::{Value, json};

use super::{decode, encode, is_xml};
use crate::{Error, Result};

fn headers(media_type: &'static str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, media_type.parse().unwrap());
    headers
}

fn json_headers() -> HeaderMap {
    let mut headers = headers("application/x-amz-json-1.0; charset=utf-8");
    headers.insert("X-Amz-Target", "AmazonSQS.ListQueues".parse().unwrap());
    headers.insert("X-Amzn-Query-Mode", "true".parse().unwrap());
    headers
}

fn post(headers: &HeaderMap, body: &[u8]) -> Result<(String, Value)> {
    decode(&Method::POST, &Uri::from_static("/"), headers, body)
}

fn form(body: &str) -> Result<(String, Value)> {
    let headers = headers("application/x-www-form-urlencoded; charset=UTF-8");
    assert!(is_xml(&Method::POST, &headers));
    post(&headers, body.as_bytes())
}

#[test]
fn sdk_query_mode_still_uses_json() {
    let headers = json_headers();
    assert!(!is_xml(&Method::POST, &headers));
    assert_eq!(
        post(&headers, b"").unwrap(),
        ("ListQueues".into(), json!({}))
    );
    let body = br#"{"MaxResults":10,"QueueNamePrefix":"a+b"}"#;
    assert_eq!(
        post(&headers, body).unwrap().1,
        json!({"MaxResults":10,"QueueNamePrefix":"a+b"})
    );
}

#[test]
fn rejects_duplicate_or_malformed_json_and_bounds_depth_and_width() {
    let headers = json_headers();
    for invalid in [
        br#"{"a":1,"\u0061":2}"#.as_slice(),
        br#"{"Entries":[{"Id":"a","Id":"b"}]}"#,
        br#"{"A":{"x":{"n":1,"n":2}}}"#,
        br#"{"a":[[[[[[[[[[[[0]]]]]]]]]]]]}"#,
        b"[]",
        b"null",
        b"{}{}",
        b"{\"a\":\"\xff\"}",
    ] {
        assert_eq!(post(&headers, invalid), Err(Error::SerializationException));
    }
    let wide = json!({"a": vec![0; 20_000]}).to_string();
    assert!(post(&headers, wide.as_bytes()).is_err());
    assert!(post(&headers, &vec![b' '; 8 * 1024 * 1024 + 1]).is_err());
}

#[test]
fn rejects_ambiguous_request_profiles() {
    let uri = Uri::from_static("/?Action=ListQueues");
    let mut json = json_headers();
    assert!(decode(&Method::GET, &uri, &json, b"").is_err());
    assert!(decode(&Method::POST, &uri, &json, b"{}").is_err());
    assert!(decode(&Method::GET, &uri, &HeaderMap::new(), b"body").is_err());
    assert!(decode(&Method::PUT, &uri, &HeaderMap::new(), b"").is_err());
    json.append("x-amz-target", "AmazonSQS.SendMessage".parse().unwrap());
    assert!(post(&json, b"{}").is_err());
    json.insert("x-amz-target", "Wrong.ListQueues".parse().unwrap());
    assert!(post(&json, b"{}").is_err());
    json.insert(
        CONTENT_TYPE,
        "application/x-www-form-urlencoded".parse().unwrap(),
    );
    assert!(post(&json, b"Action=ListQueues").is_err());
    json.remove("x-amz-target");
    json.append(CONTENT_TYPE, "application/x-amz-json-1.0".parse().unwrap());
    assert!(post(&json, b"Action=ListQueues").is_err());
    assert!(post(&headers("text/xml"), b"<ListQueues/>").is_err());
}

#[test]
fn get_decodes_filters_and_leaves_queue_path_to_dispatch() {
    let uri = Uri::from_static(
        "/123456789012/q/?Action=ReceiveMessage&AttributeName.1=All&MessageAttributeName.2=b&MessageAttributeName.1=a&MessageSystemAttributeName.1=SentTimestamp&MaxNumberOfMessages=2&WaitTimeSeconds=0",
    );
    let h = HeaderMap::new();
    assert!(is_xml(&Method::GET, &h));
    let (action, params) = decode(&Method::GET, &uri, &h, b"").unwrap();
    assert_eq!(action, "ReceiveMessage");
    assert_eq!(
        params,
        json!({"AttributeNames":["All"],"MessageAttributeNames":["a","b"],"MessageSystemAttributeNames":["SentTimestamp"],"MaxNumberOfMessages":2,"WaitTimeSeconds":0})
    );
}

#[test]
fn query_maps_preserve_tag_casing_and_string_values() {
    let (_,params) = form("Action=CreateQueue&Version=2012-11-05&QueueName=s&Tag.1.Value=&Tag.1.Key=x&Attribute.1.Name=DelaySeconds&Attribute.1.Value=2").unwrap();
    assert_eq!(
        params,
        json!({"QueueName":"s","tags":{"x":""},"Attributes":{"DelaySeconds":"2"}})
    );
    assert_eq!(
        form("Action=TagQueue&Tag.1.Key=k&Tag.1.Value=v").unwrap().1,
        json!({"Tags":{"k":"v"}})
    );
    assert_eq!(
        form("Action=UntagQueue&TagKey.1=k").unwrap().1,
        json!({"TagKeys":["k"]})
    );
}

#[test]
fn batch_entries_use_legacy_names_and_decode_form_exactly_once() {
    let (_, params) = form(concat!(
        "Action=SendMessageBatch&SendMessageBatchRequestEntry.1.Id=first",
        "&SendMessageBatchRequestEntry.1.MessageBody=a+b%2Bc%252B%0D%F0%9F%8D%8F",
        "&SendMessageBatchRequestEntry.1.MessageAttribute.1.Name=bin",
        "&SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.DataType=Binary",
        "&SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.BinaryValue=%2BA%3D%3D",
        "&SendMessageBatchRequestEntry.1.DelaySeconds=10",
        "&SendMessageBatchRequestEntry.2.Id=second",
        "&SendMessageBatchRequestEntry.2.MessageBody=ok",
    ))
    .unwrap();
    assert_eq!(
        params,
        json!({"Entries":[
            {"Id":"first","MessageBody":"a b+c%2B\r\u{1f34f}","DelaySeconds":10,"MessageAttributes":{"bin":{"DataType":"Binary","BinaryValue":"+A=="}}},
            {"Id":"second","MessageBody":"ok"}
        ]})
    );
    assert_eq!(form("Action=ChangeMessageVisibilityBatch&ChangeMessageVisibilityBatchRequestEntry.1.VisibilityTimeout=0").unwrap().1,json!({"Entries":[{"VisibilityTimeout":0}]}));
    assert_eq!(
        form("Action=DeleteMessageBatch&DeleteMessageBatchRequestEntry.1.Id=i")
            .unwrap()
            .1,
        json!({"Entries":[{"Id":"i"}]})
    );
}

#[test]
fn query_rejects_conflicts_bad_decoding_and_sparse_or_unbounded_indices() {
    for body in [
        "Version=2012-11-05",
        "Action=ListQueues&Version=1",
        "Action=ListQueues&Act%69on=ListQueues",
        "Action=SendMessage&MessageBody=%FF",
        "Action=SendMessage&MessageBody=%G0",
        "Action=SendMessage&MessageBody=%2",
        "Action=ListQueues&MaxResults=x",
        "Action=GetQueueAttributes&AttributeName.0=x",
        "Action=GetQueueAttributes&AttributeName.2=x",
        "Action=ReceiveMessage&MessageAttributeName.9999999999=x",
        "Action=SendMessageBatch&DeleteMessageBatchRequestEntry.1.Id=x",
        "Action=TagQueue&Tag.1.Key=k&Tag.1.Value=a&Tag.2.Key=k&Tag.2.Value=b",
        "Action=CreateQueue&Attribute.1.Name=x",
        "Action=TagQueue&Tag.1.Key=x&Tag.1.Value=v&Tags=y",
        "Action=SendMessage&MessageAttribute.1.Name=n&MessageAttribute.2.Name=n&MessageAttribute.1.Value.DataType=String&MessageAttribute.2.Value.DataType=String",
        "Action=SendMessage&MessageAttribute.1.Name=n&MessageAttribute.1.Value.StringListValue.1=a",
    ] {
        assert!(form(body).is_err(), "accepted {body}");
    }
}

#[test]
fn json_encodes_direct_results_empty_responses_and_legacy_headers() {
    let output = json!({"queueUrls":["abc"]});
    let response = encode(
        false,
        "ListDeadLetterSourceQueues",
        "rid",
        Ok(output.clone()),
    );
    assert_eq!(
        response.headers()[CONTENT_TYPE],
        "application/x-amz-json-1.0"
    );
    assert_eq!(response.headers()["x-amzn-RequestId"], "rid");
    assert_eq!(
        serde_json::from_slice::<Value>(response.body()).unwrap(),
        output
    );
    let response = encode(false, "DeleteQueue", "rid", Ok(Value::Null));
    assert_eq!(response.status(), 200);
    assert!(response.body().is_empty());
    let response = encode(false, "GetQueueUrl", "rid", Err(Error::QueueDoesNotExist));
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.headers()["x-amzn-query-error"],
        "AWS.SimpleQueueService.NonExistentQueue;Sender"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(response.body()).unwrap(),
        json!({"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"The specified queue does not exist."})
    );
}

fn xml(action: &str, result: Value) -> String {
    let response = encode(true, action, "rid", Ok(result));
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["x-amzn-RequestId"], "rid");
    assert!(
        response.headers()[CONTENT_TYPE]
            .to_str()
            .unwrap()
            .contains("xml")
    );
    String::from_utf8(response.into_body().to_vec()).unwrap()
}

#[test]
fn xml_preserves_carriage_returns_and_flattens_maps_and_messages() {
    let text = xml(
        "ReceiveMessage",
        json!({"Messages":[{
            "MessageId":"id", "Body":"<&>\r\n", "Attributes":{"SentTimestamp":"0"},
            "MessageAttributes":{"x&y":{"DataType":"Binary","BinaryValue":"+A=="}}
        }]}),
    );
    assert!(text.contains(r#"<ReceiveMessageResponse xmlns="http://queue.amazonaws.com/doc/2012-11-05/"><ReceiveMessageResult><Message>"#));
    assert!(text.contains("<Body>&lt;&amp;&gt;&#13;\n</Body>"));
    assert!(text.contains("<Attribute><Name>SentTimestamp</Name><Value>0</Value></Attribute>"));
    assert!(text.contains("<MessageAttribute><Name>x&amp;y</Name><Value>"));
    assert!(text.contains("<BinaryValue>+A==</BinaryValue>"));
    assert!(text.ends_with("</Message></ReceiveMessageResult><ResponseMetadata><RequestId>rid</RequestId></ResponseMetadata></ReceiveMessageResponse>"));
}

#[test]
fn xml_uses_modeled_results_for_lists_tags_batches_and_void_actions() {
    assert!(
        xml("ListQueues", json!({"QueueUrls":["a","b"],"NextToken":"x"}))
            .contains("<QueueUrl>a</QueueUrl><QueueUrl>b</QueueUrl><NextToken>x</NextToken>")
    );
    assert!(
        xml("ListQueueTags", json!({"Tags":{"x":"v"}}))
            .contains("<Tag><Key>x</Key><Value>v</Value></Tag>")
    );
    let text = xml(
        "SendMessageBatch",
        json!({"Successful":[{"Id":"a","MessageId":"m"}],"Failed":[{"Id":"b","SenderFault":false,"Code":"ServiceUnavailable"}]}),
    );
    assert!(text.contains("<SendMessageBatchResultEntry><Id>a</Id><MessageId>m</MessageId>"));
    assert!(text.contains("<BatchResultErrorEntry><Id>b</Id><SenderFault>false</SenderFault>"));
    assert!(!xml("DeleteMessage", Value::Null).contains("DeleteMessageResult"));
}

#[test]
fn expanded_one_mib_payloads_decode_identically() {
    let mut h = json_headers();
    h.insert("x-amz-target", "AmazonSQS.SendMessage".parse().unwrap());
    let escaped = "\\u002b".repeat(1024 * 1024);
    let body = format!(r#"{{"MessageBody":"{escaped}"}}"#);
    let json = post(&h, body.as_bytes()).unwrap();
    let query = form(&format!(
        "Action=SendMessage&MessageBody={}",
        "%2B".repeat(1024 * 1024)
    ))
    .unwrap();
    assert_eq!(json, query);
    assert_eq!(json.1["MessageBody"], "+".repeat(1024 * 1024));
}

#[test]
fn query_maps_system_attributes_and_botocore_empty_entries() {
    let (_, params) = form(concat!(
        "Action=SendMessage&MessageSystemAttribute.1.Name=AWSTraceHeader",
        "&MessageSystemAttribute.1.Value.DataType=String",
        "&MessageSystemAttribute.1.Value.StringValue=Root%3D1"
    ))
    .unwrap();
    assert_eq!(
        params,
        json!({"MessageSystemAttributes":{"AWSTraceHeader":{"DataType":"String","StringValue":"Root=1"}}})
    );
    assert_eq!(
        form("Action=SendMessageBatch&Entries=").unwrap().1,
        json!({"Entries":[]})
    );
}

#[test]
fn legacy_alias_is_not_automatically_prefixed() {
    let response = encode(true, "CreateQueue", "rid", Err(Error::QueueNameExists));
    let text = std::str::from_utf8(response.body()).unwrap();
    assert!(text.contains("<Type>Sender</Type><Code>QueueAlreadyExists</Code>"));
}

#[test]
fn protocol_specific_status_and_sender_or_receiver_are_preserved() {
    let response = encode(
        true,
        "DeleteMessage",
        "rid",
        Err(Error::ReceiptHandleIsInvalid),
    );
    assert_eq!(response.status(), 404);
    let response = encode(
        false,
        "DeleteMessage",
        "rid",
        Err(Error::ReceiptHandleIsInvalid),
    );
    assert_eq!(response.status(), 400);
    let response = encode(
        true,
        "ReceiveMessage",
        "rid",
        Err(Error::ServiceUnavailable),
    );
    assert_eq!(response.status(), 503);
    assert_eq!(response.headers()["x-amzn-RequestId"], "rid");
    let text = std::str::from_utf8(response.body()).unwrap();
    assert!(text.contains("<Error><Type>Receiver</Type><Code>ServiceUnavailable</Code><Message>"));
    assert!(text.ends_with("</Error><RequestId>rid</RequestId></ErrorResponse>"));
}
