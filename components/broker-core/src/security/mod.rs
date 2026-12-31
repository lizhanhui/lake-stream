//! Protocol-agnostic authentication, authorization, and audit primitives shared across
//! `protocol-kafka` (`tower` middleware) and `protocol-mqtt` (`SessionActor` boundaries).

pub mod providers;

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::config::BrokerConfig;
use crate::routing::kafka_topic_to_routing_filter;

pub use providers::{
    AclEffect, AclRule, AllowAllAuthorizer, AllowAnonymousAuthenticator, LogAuditSink,
    MemoryAuditSink, NoopAuditSink, ScramSha256Authenticator, StaticAclAuthorizer,
    StaticUserAuthenticator,
};

/// Origin protocol of an authenticated connection or request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProtocolKind {
    Kafka,
    Mqtt,
    Sqs,
}

impl fmt::Display for ProtocolKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Kafka => f.write_str("kafka"),
            Self::Mqtt => f.write_str("mqtt"),
            Self::Sqs => f.write_str("sqs"),
        }
    }
}

/// Principal category attached to every authenticated session or request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrincipalKind {
    Anonymous,
    User,
    Service,
}

/// Authenticated identity carried through protocol middleware and handlers.
///
/// Uses `Cow<'static, str>` so `Principal::anonymous()` and its clones perform **zero** heap
/// allocations on the hot path.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Principal {
    pub kind: PrincipalKind,
    pub name: Cow<'static, str>,
}

impl Principal {
    #[inline]
    pub const fn anonymous() -> Self {
        Self {
            kind: PrincipalKind::Anonymous,
            name: Cow::Borrowed("anonymous"),
        }
    }

    pub fn user(name: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: PrincipalKind::User,
            name: name.into(),
        }
    }

    pub fn service(name: impl Into<Cow<'static, str>>) -> Self {
        Self {
            kind: PrincipalKind::Service,
            name: name.into(),
        }
    }

    #[inline]
    pub fn is_anonymous(&self) -> bool {
        self.kind == PrincipalKind::Anonymous
    }
}

impl fmt::Display for Principal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            PrincipalKind::Anonymous => f.write_str("anonymous"),
            PrincipalKind::User => write!(f, "user:{}", self.name),
            PrincipalKind::Service => write!(f, "service:{}", self.name),
        }
    }
}

/// Credentials presented during connection authentication.
#[derive(Clone, PartialEq, Eq)]
pub enum AuthCredentials {
    Anonymous,
    UserPassword { username: String, password: Vec<u8> },
}

impl fmt::Debug for AuthCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Anonymous => f.write_str("AuthCredentials::Anonymous"),
            Self::UserPassword { username, .. } => f
                .debug_struct("AuthCredentials::UserPassword")
                .field("username", username)
                .field_with("password", |f| f.write_str("<redacted>"))
                .finish(),
        }
    }
}

/// Authentication failure reason with SNAFU virtual stack trace formatting.
#[derive(snafu::Snafu)]
#[snafu(visibility(pub))]
#[snafu_virtstack::stack_trace_debug]
pub enum AuthError {
    #[snafu(display("anonymous access is disabled"))]
    AnonymousNotAllowed {
        #[snafu(implicit)]
        location: snafu::Location,
    },
    #[snafu(display("invalid credentials"))]
    InvalidCredentials {
        #[snafu(implicit)]
        location: snafu::Location,
    },
    #[snafu(display("authentication error: {message}"))]
    Internal {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },
}

/// Canonical resource target for cross-protocol ACL evaluation.
///
/// Kafka dot-delimited topic names (`home.room.23`) and MQTT slash-delimited topic names
/// (`home/room/23`) normalize into the same `AclResource::Topic("home/room/23")` namespace.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AclResource {
    Topic(String),
    TopicFilter(String),
    Group(String),
    Queue {
        account: String,
        region: String,
        name: String,
    },
    QueueList {
        account: String,
        region: String,
    },
    Cluster,
}

impl AclResource {
    /// Construct a canonical topic ACL resource from a Kafka topic name (`a.b.c` -> `a/b/c`).
    pub fn kafka_topic(name: &str) -> Self {
        Self::Topic(kafka_topic_to_routing_filter(name))
    }

    /// Construct a canonical topic ACL resource from a concrete MQTT topic (`a/b/c`).
    pub fn mqtt_topic(name: &str) -> Self {
        Self::Topic(name.to_string())
    }

    pub fn mqtt_filter(filter: &str) -> Self {
        Self::TopicFilter(filter.to_string())
    }

    pub fn group(group_id: &str) -> Self {
        Self::Group(group_id.to_string())
    }
}

impl fmt::Display for AclResource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Topic(t) => write!(f, "topic:{t}"),
            Self::TopicFilter(tf) => write!(f, "filter:{tf}"),
            Self::Group(g) => write!(f, "group:{g}"),
            Self::Queue {
                account,
                region,
                name,
            } => write!(f, "arn:aws:sqs:{region}:{account}:{name}"),
            Self::QueueList { account, region } => write!(f, "arn:aws:sqs:{region}:{account}:*"),
            Self::Cluster => f.write_str("cluster"),
        }
    }
}

macro_rules! sqs_actions {
    ($($action:ident),+ $(,)?) => {
        /// SQS permission names, independent of Kafka and MQTT operations.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum SqsAction { $($action),+ }

        impl SqsAction {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$action => stringify!($action)),+ }
            }

            /// Batch requests require the corresponding single-message permission.
            pub fn from_action(action: &str) -> Option<Self> {
                match action {
                    "SendMessageBatch" => Some(Self::SendMessage),
                    "DeleteMessageBatch" => Some(Self::DeleteMessage),
                    "ChangeMessageVisibilityBatch" => Some(Self::ChangeMessageVisibility),
                    $(stringify!($action) => Some(Self::$action),)+
                    _ => None,
                }
            }
        }
    };
}

sqs_actions!(
    CreateQueue,
    DeleteQueue,
    GetQueueUrl,
    GetQueueAttributes,
    SetQueueAttributes,
    ListQueues,
    SendMessage,
    ReceiveMessage,
    DeleteMessage,
    ChangeMessageVisibility,
    PurgeQueue,
    TagQueue,
    UntagQueue,
    ListQueueTags,
    ListDeadLetterSourceQueues,
    AddPermission,
    RemovePermission,
    StartMessageMoveTask,
    CancelMessageMoveTask,
    ListMessageMoveTasks,
);

/// Operation checked by an [`Authorizer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AclOperation {
    Read,
    Write,
    Create,
    Delete,
    Alter,
    AlterConfigs,
    Describe,
    DescribeConfigs,
    Sqs(SqsAction),
    All,
}

impl fmt::Display for AclOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Create => "create",
            Self::Delete => "delete",
            Self::Alter => "alter",
            Self::AlterConfigs => "alter_configs",
            Self::Describe => "describe",
            Self::DescribeConfigs => "describe_configs",
            Self::Sqs(action) => return write!(f, "sqs:{}", action.as_str()),
            Self::All => "all",
        };
        f.write_str(s)
    }
}

/// Result of an authorization check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthzDecision {
    Allow,
    Deny { reason: String },
}

impl AuthzDecision {
    pub fn deny(reason: impl Into<String>) -> Self {
        Self::Deny {
            reason: reason.into(),
        }
    }

    pub fn is_allowed(&self) -> bool {
        matches!(self, Self::Allow)
    }
}

/// Outcome recorded on an [`AuditEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditOutcome {
    Allowed,
    Denied,
    Error,
}

impl fmt::Display for AuditOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allowed => f.write_str("allowed"),
            Self::Denied => f.write_str("denied"),
            Self::Error => f.write_str("error"),
        }
    }
}

/// Structured audit log record emitted for security-relevant and administrative actions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditEvent {
    pub timestamp_ms: u64,
    pub protocol: ProtocolKind,
    pub principal: Principal,
    pub client_host: String,
    pub client_id: String,
    pub action: String,
    pub resource: String,
    pub outcome: AuditOutcome,
    pub error_code: i16,
}

impl AuditEvent {
    pub fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}

/// Pluggable authentication provider shared by Kafka and MQTT listeners.
#[async_trait::async_trait]
pub trait Authenticator: Send + Sync + 'static {
    /// Zero-allocation fast-path hint: returns `true` when [`AuthCredentials::Anonymous`] is
    /// unconditionally accepted as [`Principal::anonymous()`] without async I/O.
    #[inline]
    fn allows_anonymous_fast(&self) -> bool {
        false
    }

    async fn authenticate(
        &self,
        protocol: ProtocolKind,
        creds: &AuthCredentials,
        client_host: &str,
    ) -> Result<Principal, AuthError>;
}

/// Pluggable authorization provider shared by Kafka and MQTT listeners.
#[async_trait::async_trait]
pub trait Authorizer: Send + Sync + 'static {
    /// Zero-allocation fast-path hint: returns `true` when every `(principal, op, resource)` is
    /// unconditionally allowed, letting middleware skip ACL traversal and future boxing.
    #[inline]
    fn is_allow_all(&self) -> bool {
        false
    }

    async fn authorize(
        &self,
        principal: &Principal,
        op: AclOperation,
        resource: &AclResource,
    ) -> AuthzDecision;
}

/// Non-blocking structured audit sink shared by Kafka and MQTT listeners.
pub trait AuditSink: Send + Sync + 'static {
    /// Returns `false` when audit recording is disabled so callers can skip formatting work.
    #[inline]
    fn is_enabled(&self) -> bool {
        true
    }

    fn record(&self, event: AuditEvent);
}

/// Step outcome in an MQTT 5.0 Enhanced Authentication (`AUTH` `0xF0`, §4.12) exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthExchangeStep {
    /// Server sends `AUTH(0x18 Continue authentication)` with challenge `data`.
    Continue { data: Vec<u8> },
    /// Exchange succeeded; server sends `CONNACK(0x00)` (or `AUTH(0x00)` on re-auth) with
    /// optional `final_data`.
    Success {
        principal: Principal,
        final_data: Option<Vec<u8>>,
    },
    /// Authentication failed; server rejects with `CONNACK` / `DISCONNECT` (`0x87 Not Authorized`).
    Fail { reason: String },
}

/// Stateful per-connection enhanced authentication session driven across `CONNECT`/`AUTH` frames.
#[async_trait::async_trait]
pub trait EnhancedAuthSession: Send + Sync {
    async fn step(&mut self, client_data: Option<&[u8]>) -> Result<AuthExchangeStep, AuthError>;
}

/// Pluggable multi-step enhanced authenticator for MQTT 5.0 `AUTH` (§4.12 / §4.12.1).
#[async_trait::async_trait]
pub trait EnhancedAuthenticator: Send + Sync + 'static {
    /// Returns `true` if `method` (e.g. `"SCRAM-SHA-256"`) is supported.
    fn supports_method(&self, method: &str) -> bool;

    /// Begin a new authentication or re-authentication exchange.
    async fn start(
        &self,
        method: &str,
        client_data: Option<&[u8]>,
        client_host: &str,
    ) -> Result<(Box<dyn EnhancedAuthSession>, AuthExchangeStep), AuthError>;
}

/// Bundle of shared AuthN, AuthZ, and Audit services hosted on [`crate::BrokerContext`].
pub struct SecurityServices {
    pub authenticator: Arc<dyn Authenticator>,
    pub enhanced_authenticator: Option<Arc<dyn EnhancedAuthenticator>>,
    pub authorizer: Arc<dyn Authorizer>,
    pub audit: Arc<dyn AuditSink>,
}

impl SecurityServices {
    pub fn new(
        authenticator: Arc<dyn Authenticator>,
        authorizer: Arc<dyn Authorizer>,
        audit: Arc<dyn AuditSink>,
    ) -> Arc<Self> {
        Arc::new(Self {
            authenticator,
            enhanced_authenticator: None,
            authorizer,
            audit,
        })
    }

    pub fn with_enhanced_authenticator(
        authenticator: Arc<dyn Authenticator>,
        enhanced_authenticator: Arc<dyn EnhancedAuthenticator>,
        authorizer: Arc<dyn Authorizer>,
        audit: Arc<dyn AuditSink>,
    ) -> Arc<Self> {
        Arc::new(Self {
            authenticator,
            enhanced_authenticator: Some(enhanced_authenticator),
            authorizer,
            audit,
        })
    }

    pub fn from_config(config: &BrokerConfig) -> Arc<Self> {
        Arc::new(Self {
            authenticator: Arc::new(AllowAnonymousAuthenticator::new(config.allow_anonymous)),
            enhanced_authenticator: None,
            authorizer: Arc::new(AllowAllAuthorizer),
            audit: Arc::new(LogAuditSink::new(config.audit_log_enabled)),
        })
    }
}

#[cfg(test)]
mod sqs_tests {
    use super::*;

    #[tokio::test]
    async fn sqs_rules_do_not_match_topics_other_scopes_or_other_grants() {
        let queue = |account: &str| AclResource::Queue {
            account: account.into(),
            region: "us-east-1".into(),
            name: "orders".into(),
        };
        let scope = AclResource::QueueList {
            account: "123456789012".into(),
            region: "us-east-1".into(),
        };
        let orders = queue("123456789012");
        let delete = AclOperation::Sqs(SqsAction::DeleteMessage);
        let list = AclOperation::Sqs(SqsAction::ListQueues);
        let user = Principal::user("reader");
        let acl = StaticAclAuthorizer::new(
            false,
            vec![
                AclRule::allow(Some("reader"), delete, orders.clone()),
                AclRule::allow(Some("reader"), list, scope.clone()),
                AclRule::allow(
                    Some("reader"),
                    AclOperation::All,
                    AclResource::mqtt_topic("*"),
                ),
            ],
        );
        assert!(acl.authorize(&user, delete, &orders).await.is_allowed());
        assert!(acl.authorize(&user, list, &scope).await.is_allowed());
        assert!(!acl.authorize(&user, list, &orders).await.is_allowed());
        assert!(
            !acl.authorize(&user, delete, &queue("000000000000"))
                .await
                .is_allowed()
        );
        assert!(
            !acl.authorize(&user, AclOperation::Sqs(SqsAction::DeleteQueue), &orders)
                .await
                .is_allowed()
        );
        assert_eq!(
            SqsAction::from_action("DeleteMessageBatch"),
            Some(SqsAction::DeleteMessage)
        );
        assert_eq!(SqsAction::from_action("DeleteQueueBatch"), None);
        assert_eq!(delete.to_string(), "sqs:DeleteMessage");
        assert_eq!(
            orders.to_string(),
            "arn:aws:sqs:us-east-1:123456789012:orders"
        );
        assert_eq!(ProtocolKind::Sqs.to_string(), "sqs");
    }
}
