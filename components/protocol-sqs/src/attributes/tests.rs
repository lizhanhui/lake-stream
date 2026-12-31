use super::*;

fn validate(input: &Value) -> Result<usize> {
    super::validate(input, false)
}

fn validate_selectors(input: &Value) -> Result<()> {
    super::validate_selectors(input, false)
}

const TRACE: &str = "Root=1-67891233-abcdef012345678912345678;Parent=53995c3f42cd8ad8;Sampled=1";

fn message() -> Value {
    json!({
        "MessageBody":"lake + 水\r\n<&",
        "MessageAttributes":{
            "z":{"DataType":"String","StringValue":"á\r<&"},
            "tx.n":{"DataType":"Number.int","StringValue":"+00012.3000"},
            "tx.b":{"DataType":"Binary.raw","BinaryValue":"AP8="}
        },
        "MessageSystemAttributes":{"AWSTraceHeader":{"DataType":"String","StringValue":TRACE}},
        "MessageGroupId":"tenant/1"
    })
}

#[test]
fn send_counts_bytes_and_checksums_original_values() {
    let send = message();
    assert_eq!(validate(&send), Ok(67));
    assert_eq!(
        sent(&send),
        json!({
            "MD5OfMessageBody":"4c87c28ccf7f28f944515ffc78b141df",
            "MD5OfMessageAttributes":"85650be87667eed6a8fd14a65a09bca6",
            "MD5OfMessageSystemAttributes":"454e79bd669b26516ac36dd6c43ff305"
        })
    );
    assert_eq!(
        sent(&json!({"MessageBody":"a","MessageAttributes":{}})),
        json!({
            "MD5OfMessageBody":"0cc175b9c0f1b6a831c399e269772661"
        })
    );
}

#[test]
fn receive_hashes_only_selected_normalized_attributes() {
    let send = message();
    let system = BTreeMap::from([
        ("SenderId".into(), "id".into()),
        ("SentTimestamp".into(), "123".into()),
    ]);
    let request = json!({
        "MessageAttributeNames":["tx.*"],"MessageSystemAttributeNames":["AWSTraceHeader","MessageGroupId"],
        "AttributeNames":["SenderId"]
    });
    assert_eq!(validate_selectors(&request), Ok(()));
    assert_eq!(
        received(&request, &send, system.clone()),
        json!({
            "Body":send["MessageBody"],"MD5OfBody":"4c87c28ccf7f28f944515ffc78b141df",
            "MessageAttributes":{
                "tx.n":{"DataType":"Number.int","StringValue":"12.3"},
                "tx.b":send["MessageAttributes"]["tx.b"]
            },
            "MD5OfMessageAttributes":"506053b80ae41ee3e8e7287b9ed6f367",
            "Attributes":{"AWSTraceHeader":TRACE,"MessageGroupId":"tenant/1","SenderId":"id"}
        })
    );
    for (name, md5) in [
        ("All", "688eb03c41de76cd40918aff47318f13"),
        (".*", "688eb03c41de76cd40918aff47318f13"),
        ("tx.n", "6780bae38b9213f57ff3767f5fcb2b97"),
    ] {
        let input = json!({"MessageAttributeNames":[name],"AttributeNames":["All"]});
        let out = received(&input, &send, system.clone());
        assert_eq!(out["MD5OfMessageAttributes"], md5);
        assert_eq!(out["Attributes"]["SentTimestamp"], "123");
    }
    for input in [json!({}), json!({"MessageAttributeNames":["t.*","TX.n"]})] {
        assert_eq!(
            received(&input, &send, system.clone()),
            json!({
                "Body":send["MessageBody"],"MD5OfBody":"4c87c28ccf7f28f944515ffc78b141df"
            })
        );
    }
}

#[test]
fn rejects_invalid_selectors_and_fifo_attempt_id() {
    for request in [
        json!({"MessageAttributeNames":["x*"]}),
        json!({"MessageAttributeNames":["..*"]}),
        json!({"MessageAttributeNames":"All"}),
        json!({"MessageSystemAttributeNames":[true]}),
        json!({"AttributeNames":["Unknown"]}),
        json!({"ReceiveRequestAttemptId":"abc"}),
    ] {
        assert_eq!(
            validate_selectors(&request),
            Err(Error::InvalidParameterValue)
        );
    }
}

#[test]
fn body_and_group_boundaries() {
    let body = "\t\n\r \u{d7ff}\u{e000}\u{fffd}\u{10000}\u{10ffff}";
    assert_eq!(
        validate(&json!({"MessageBody":body,"MessageGroupId":"!".repeat(128)})),
        Ok(body.len())
    );
    assert_eq!(validate(&json!({})), Err(Error::MissingParameter));
    for body in ["\0", "\u{b}", "\u{1f}", "\u{fffe}", "\u{ffff}"] {
        assert_eq!(
            validate(&json!({"MessageBody":body})),
            Err(Error::InvalidMessageContents)
        );
    }
    for group in ["", "a b", "Ⅲ", &"x".repeat(129)] {
        assert_eq!(
            validate(&json!({"MessageBody":"a","MessageGroupId":group})),
            Err(Error::InvalidParameterValue)
        );
    }
    assert!(validate(&json!({"MessageBody":""})).is_err());
    assert!(validate(&json!({"MessageBody":"a","MessageDeduplicationId":"id"})).is_err());
}

#[test]
fn hundred_attribute_quota_is_not_batch_quota() {
    let mut send = json!({"MessageBody":"x","MessageAttributes":{}});
    for count in 1..=101 {
        send["MessageAttributes"][format!("a{count}")] =
            json!({"DataType":"String","StringValue":"x"});
        if matches!(count, 10 | 11 | 100 | 101) {
            assert_eq!(validate(&send).is_ok(), count <= 100);
        }
    }
}

fn single_attribute(name: &str, value: Value) -> Value {
    json!({"MessageBody":"x","MessageAttributes":{(name):value}})
}

#[test]
fn validates_names_types_values_and_list_fields() {
    let mut attr = json!({"DataType":"String","StringValue":"x"});
    for name in [
        "",
        ".a",
        "a.",
        "a..b",
        "aWs.X",
        "AMAzon.X",
        "@",
        "é",
        &"x".repeat(257),
    ] {
        assert!(validate(&single_attribute(name, attr.clone())).is_err());
    }
    attr["DataType"] = json!(format!("String.{}", "x".repeat(249)));
    assert_eq!(
        validate(&single_attribute(&"a".repeat(256), attr.clone())),
        Ok(514)
    );
    attr["DataType"] = json!(format!("String.{}", "x".repeat(250)));
    for invalid in [
        attr,
        json!({}),
        json!({"DataType":"String.","StringValue":"x"}),
        json!({"DataType":"Unknown","StringValue":"x"}),
        json!({"DataType":"String","StringValue":""}),
        json!({"DataType":"Binary","BinaryValue":""}),
        json!({"DataType":"Binary","BinaryValue":"!"}),
        json!({"DataType":"String","StringValue":"\0"}),
        json!({"DataType":"Binary","StringValue":"x"}),
        json!({"DataType":"String","StringValue":"x","BinaryValue":"YQ=="}),
        json!({"DataType":"String","StringValue":"x","StringListValues":[]}),
        json!({"DataType":"Binary","BinaryValue":"YQ==","BinaryListValues":[]}),
    ] {
        assert!(validate(&single_attribute("a", invalid)).is_err());
    }
}

#[test]
fn supports_exact_decimal_range_without_rounding() {
    let number = |s: &str| single_attribute("n", json!({"DataType":"Number","StringValue":s}));
    for (raw, canonical) in [
        ("-000.000", "0"),
        ("0.001200e+4", "12"),
        ("-1E-2", "-0.01"),
        (".3", "0.3"),
        ("12.0e2", "1200"),
    ] {
        let send = number(raw);
        assert!(validate(&send).is_ok());
        let out = received(
            &json!({"MessageAttributeNames":["All"]}),
            &send,
            BTreeMap::new(),
        );
        assert_eq!(out["MessageAttributes"]["n"]["StringValue"], canonical);
    }
    for valid in ["1e-128", "-1.0e126", "9.99999e125", &"9".repeat(38)] {
        assert!(validate(&number(valid)).is_ok());
    }
    for invalid in [
        ".",
        "+",
        "1e",
        "nan",
        " 1",
        "0.99999e-128",
        "-1.0001e126",
        "1e127",
        "1e9999999999999999999",
        &"9".repeat(39),
    ] {
        assert!(validate(&number(invalid)).is_err());
    }
}

#[test]
fn only_accepts_bounded_string_xray_headers() {
    let mut send = message();
    for bad in [
        "invalid",
        "Root=1-a-b",
        "Parent=53995c3f42cd8ad8",
        &format!("{TRACE};Sampled=0"),
        &format!("{TRACE};Extra={}", "x".repeat(1024)),
    ] {
        send["MessageSystemAttributes"]["AWSTraceHeader"]["StringValue"] = json!(bad);
        assert!(validate(&send).is_err());
    }
    send["MessageSystemAttributes"] = json!({"Unknown":{"DataType":"String","StringValue":TRACE}});
    assert!(validate(&send).is_err());
    send["MessageSystemAttributes"] =
        json!({"AWSTraceHeader":{"DataType":"String.trace","StringValue":TRACE}});
    assert!(validate(&send).is_err());
}
