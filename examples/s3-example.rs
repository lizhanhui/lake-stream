// Example: interact with object storage via `extent_node::s3::S3Client` (backed by `object_store`).
//
// Supports any configured `OBJECT_STORE_URL` scheme:
// - `s3://<bucket>`   (AWS S3, Tencent Cloud COS, MinIO; uses AWS_* env / IRSA / IMDS)
// - `gs://<bucket>`   (Google Cloud Storage; uses GOOGLE_SERVICE_ACCOUNT* / ADC)
// - `az://<container>` (Azure Blob Storage; uses AZURE_STORAGE_* / managed identity)
// - `file://<dir>`    (local filesystem)
// - `memory://`       (in-memory store, default when neither OBJECT_STORE_URL nor S3_BUCKET is set)
//
// Example (Tencent Cloud COS):
//   OBJECT_STORE_URL=s3://my-bucket-1250000000 \
//   AWS_REGION=ap-guangzhou \
//   AWS_ENDPOINT_URL=https://cos.ap-guangzhou.myqcloud.com \
//   AWS_ACCESS_KEY_ID=<SECRET_ID> \
//   AWS_SECRET_ACCESS_KEY=<SECRET_KEY> \
//   cargo run --example s3-example
//
// Example (Local in-memory smoke run):
//   OBJECT_STORE_URL=memory:// cargo run --example s3-example

use common::config::ObjectStorageConfig;
use extent_node::s3::S3Client;

#[tokio::main]
async fn main() {
    env_logger::init();

    let object_store_url = std::env::var("OBJECT_STORE_URL").unwrap_or_else(|_| {
        std::env::var("S3_BUCKET")
            .or_else(|_| std::env::var("S3_BUCKET_NAME"))
            .map(|b| format!("s3://{b}"))
            .unwrap_or_else(|_| "memory://".to_string())
    });
    let s3_path_style = std::env::var("S3_PATH_STYLE")
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or_else(|_| {
            std::env::var("AWS_S3_ADDRESSING_STYLE")
                .map(|v| v.eq_ignore_ascii_case("path"))
                .unwrap_or(false)
        });

    let cfg = ObjectStorageConfig {
        object_store_url,
        s3_path_style,
        ..Default::default()
    };

    let client = S3Client::new(&cfg)
        .await
        .expect("object store should initialize");
    let key = "s3-example-test/hello.txt";

    // Put object
    let body = b"hello from s3-example";
    match client.put_object(key, body.to_vec()).await {
        Ok(()) => println!("put_object: ok, bucket={}, key={}", client.bucket(), key),
        Err(e) => eprintln!("put_object failed: {e:?}"),
    }

    // Get object
    match client.get_object(key).await {
        Ok(data) => println!(
            "get_object: ok, key={}, size={}, body={}",
            key,
            data.len(),
            String::from_utf8_lossy(&data),
        ),
        Err(e) => eprintln!("get_object failed: {e:?}"),
    }

    // Delete object
    match client.delete_object(key).await {
        Ok(()) => println!("delete_object: ok, key={}", key),
        Err(e) => eprintln!("delete_object failed: {e:?}"),
    }
}
