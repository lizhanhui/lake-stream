use std::fs;
use std::path::Path;

#[test]
fn adapter_uses_broker_core_without_direct_sql_or_topic_routing() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let manifest = fs::read_to_string(root.join("../../Cargo.toml")).unwrap();
    assert!(manifest.contains("\"components/protocol-sqs\""));
    let direct = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    assert!(direct.contains("broker-core"));
    for forbidden in [
        "sqlx",
        "mysql",
        "refinery",
        "protocol-kafka",
        "protocol-mqtt",
    ] {
        assert!(
            !direct.contains(forbidden),
            "direct dependency: {forbidden}"
        );
    }
    check_source(&root.join("src"));
}

fn check_source(path: &Path) {
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            check_source(&path);
        } else if path.extension().is_some_and(|s| s == "rs") {
            let text = fs::read_to_string(&path).unwrap();
            for forbidden in [
                "BindingStore",
                "BrokerRegistry",
                "BrokerMetadataStore",
                "TopicCatalog",
                "PublishRouter",
                "sqlx::",
                "BrokerMesh",
                "mesh::",
            ] {
                assert!(!text.contains(forbidden), "{path:?}: {forbidden}");
            }
        }
    }
}
