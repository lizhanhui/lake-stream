use std::fs;
use std::path::Path;

#[test]
fn sql_free_adapter_is_a_workspace_member() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let manifest = fs::read_to_string(root.join("../../Cargo.toml")).unwrap();
    assert!(manifest.contains("\"components/protocol-sqs\""));
    let direct = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    for forbidden in ["sqlx", "mysql", "broker-core", "refinery"] {
        assert!(!direct.contains(forbidden));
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
                "BrokerContext",
                "BrokerRegistry",
                "BrokerMetadataStore",
                "TopicCatalog",
                "PublishRouter",
                "sqlx::",
                "broker_core::",
                "mesh::",
            ] {
                assert!(!text.contains(forbidden), "{path:?}: {forbidden}");
            }
        }
    }
}
