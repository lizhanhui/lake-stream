//! Cloud vendor-specific IMDS provider implementations.

pub mod aliyun;
pub mod aws;
pub mod azure;
pub mod gcp;
pub mod tencent;

pub use aliyun::AliyunProvider;
pub use aws::AwsProvider;
pub use azure::AzureProvider;
pub use gcp::GcpProvider;
pub use tencent::TencentCloudProvider;
