//! Built-in default and static AuthN, AuthZ, and Audit providers.

use std::collections::HashMap;
use std::fmt;

use log::{info, warn};
use parking_lot::Mutex;

use crate::routing::{TopicFilter, parse_shared_subscription};

use super::{
    AclOperation, AclResource, AuditEvent, AuditOutcome, AuditSink, AuthCredentials, AuthError,
    Authenticator, Authorizer, AuthzDecision, Principal, ProtocolKind,
};

/// Constant-time byte-slice equality check to avoid timing side channels on password verification.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let len_eq = a.len() == b.len();
    let max_len = a.len().max(b.len());
    let mut diff = 0u8;
    for i in 0..max_len {
        let ba = a.get(i).copied().unwrap_or(0);
        let bb = b.get(i).copied().unwrap_or(0);
        diff |= ba ^ bb;
    }
    len_eq && diff == 0
}

/// Default authenticator used when no external identity provider is configured.
///
/// Permits [`AuthCredentials::Anonymous`] when `allow_anonymous = true`, and always rejects
/// explicit username/password credentials so unconfigured brokers never silently accept
/// arbitrary credentials.
#[derive(Debug, Clone, Copy)]
pub struct AllowAnonymousAuthenticator {
    allow_anonymous: bool,
}

impl AllowAnonymousAuthenticator {
    pub fn new(allow_anonymous: bool) -> Self {
        Self { allow_anonymous }
    }
}

#[async_trait::async_trait]
impl Authenticator for AllowAnonymousAuthenticator {
    #[inline]
    fn allows_anonymous_fast(&self) -> bool {
        self.allow_anonymous
    }

    async fn authenticate(
        &self,
        _protocol: ProtocolKind,
        creds: &AuthCredentials,
        _client_host: &str,
    ) -> Result<Principal, AuthError> {
        match creds {
            AuthCredentials::Anonymous => {
                if self.allow_anonymous {
                    Ok(Principal::anonymous())
                } else {
                    Err(AuthError::AnonymousNotAllowed)
                }
            }
            AuthCredentials::UserPassword { .. } => Err(AuthError::InvalidCredentials),
        }
    }
}

/// In-memory username/password authenticator for static deployments and integration testing.
#[derive(Clone)]
pub struct StaticUserAuthenticator {
    users: HashMap<String, Vec<u8>>,
    allow_anonymous: bool,
}

impl StaticUserAuthenticator {
    pub fn new(allow_anonymous: bool) -> Self {
        Self {
            users: HashMap::new(),
            allow_anonymous,
        }
    }

    pub fn with_user(mut self, username: impl Into<String>, password: impl Into<Vec<u8>>) -> Self {
        self.users.insert(username.into(), password.into());
        self
    }
}

impl fmt::Debug for StaticUserAuthenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticUserAuthenticator")
            .field("user_count", &self.users.len())
            .field("allow_anonymous", &self.allow_anonymous)
            .finish()
    }
}

#[async_trait::async_trait]
impl Authenticator for StaticUserAuthenticator {
    #[inline]
    fn allows_anonymous_fast(&self) -> bool {
        self.allow_anonymous
    }

    async fn authenticate(
        &self,
        _protocol: ProtocolKind,
        creds: &AuthCredentials,
        _client_host: &str,
    ) -> Result<Principal, AuthError> {
        match creds {
            AuthCredentials::Anonymous => {
                if self.allow_anonymous {
                    Ok(Principal::anonymous())
                } else {
                    Err(AuthError::AnonymousNotAllowed)
                }
            }
            AuthCredentials::UserPassword { username, password } => {
                match self.users.get(username) {
                    Some(expected) if ct_eq(expected, password) => {
                        Ok(Principal::user(username.clone()))
                    }
                    _ => Err(AuthError::InvalidCredentials),
                }
            }
        }
    }
}

/// Default authorizer that permits every operation.
#[derive(Debug, Clone, Copy, Default)]
pub struct AllowAllAuthorizer;

#[async_trait::async_trait]
impl Authorizer for AllowAllAuthorizer {
    #[inline]
    fn is_allow_all(&self) -> bool {
        true
    }

    async fn authorize(
        &self,
        _principal: &Principal,
        _op: AclOperation,
        _resource: &AclResource,
    ) -> AuthzDecision {
        AuthzDecision::Allow
    }
}

/// Effect of an [`AclRule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclEffect {
    Allow,
    Deny,
}

/// Single static ACL rule evaluated by [`StaticAclAuthorizer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclRule {
    /// `None` matches any principal; `Some(p)` matches `principal.to_string() == p` or `principal.name == p`.
    pub principal: Option<String>,
    pub operation: AclOperation,
    pub resource: AclResource,
    pub effect: AclEffect,
}

impl AclRule {
    pub fn allow(
        principal: Option<impl Into<String>>,
        operation: AclOperation,
        resource: AclResource,
    ) -> Self {
        Self {
            principal: principal.map(Into::into),
            operation,
            resource,
            effect: AclEffect::Allow,
        }
    }

    pub fn deny(
        principal: Option<impl Into<String>>,
        operation: AclOperation,
        resource: AclResource,
    ) -> Self {
        Self {
            principal: principal.map(Into::into),
            operation,
            resource,
            effect: AclEffect::Deny,
        }
    }

    fn matches(&self, principal: &Principal, op: AclOperation, resource: &AclResource) -> bool {
        if let Some(ref rule_principal) = self.principal
            && rule_principal != "*"
            && rule_principal.as_str() != principal.name.as_ref()
            && rule_principal != &principal.to_string()
        {
            return false;
        }
        if self.operation != AclOperation::All && self.operation != op {
            return false;
        }
        resource_matches(&self.resource, resource)
    }
}

fn strip_share_prefix(filter: &str) -> &str {
    if let Ok(Some((_, inner))) = parse_shared_subscription(filter) {
        inner
    } else {
        filter
    }
}

fn resource_matches(rule: &AclResource, target: &AclResource) -> bool {
    match (rule, target) {
        (AclResource::Cluster, AclResource::Cluster) => true,
        (AclResource::Group(pat), AclResource::Group(g)) => pat == "*" || pat == g,
        (AclResource::Topic(pat), AclResource::Topic(t))
        | (AclResource::TopicFilter(pat), AclResource::Topic(t)) => {
            if pat == "*" || pat == t {
                return true;
            }
            TopicFilter::parse(pat)
                .map(|tf| tf.matches(t))
                .unwrap_or(false)
        }
        (AclResource::Topic(pat), AclResource::TopicFilter(tf_raw))
        | (AclResource::TopicFilter(pat), AclResource::TopicFilter(tf_raw)) => {
            let clean_target = strip_share_prefix(tf_raw);
            if pat == "*" || pat == clean_target || pat == tf_raw {
                return true;
            }
            match (TopicFilter::parse(pat), TopicFilter::parse(clean_target)) {
                (Ok(rule_tf), Ok(req_tf)) => rule_tf.overlaps(&req_tf),
                _ => false,
            }
        }
        _ => false,
    }
}

/// Static ACL authorizer with **explicit-deny overrides allow** semantics and configurable default.
#[derive(Debug, Clone)]
pub struct StaticAclAuthorizer {
    rules: Vec<AclRule>,
    default_allow: bool,
}

impl StaticAclAuthorizer {
    pub fn new(default_allow: bool, rules: Vec<AclRule>) -> Self {
        Self {
            rules,
            default_allow,
        }
    }
}

#[async_trait::async_trait]
impl Authorizer for StaticAclAuthorizer {
    async fn authorize(
        &self,
        principal: &Principal,
        op: AclOperation,
        resource: &AclResource,
    ) -> AuthzDecision {
        let mut matched_allow = false;
        for rule in &self.rules {
            if !rule.matches(principal, op, resource) {
                continue;
            }
            match rule.effect {
                AclEffect::Deny => {
                    return AuthzDecision::deny(format!(
                        "principal '{principal}' denied {op} on {resource} by explicit deny rule"
                    ));
                }
                AclEffect::Allow => {
                    matched_allow = true;
                }
            }
        }
        if matched_allow || self.default_allow {
            AuthzDecision::Allow
        } else {
            AuthzDecision::deny(format!(
                "principal '{principal}' not permitted to {op} on {resource}"
            ))
        }
    }
}

/// Structured audit sink emitting to the `lake_broker::audit` log target.
#[derive(Debug, Clone, Copy)]
pub struct LogAuditSink {
    enabled: bool,
}

impl LogAuditSink {
    pub fn new(enabled: bool) -> Self {
        Self { enabled }
    }
}

impl AuditSink for LogAuditSink {
    #[inline]
    fn is_enabled(&self) -> bool {
        self.enabled
    }

    fn record(&self, event: AuditEvent) {
        if !self.enabled {
            return;
        }
        match event.outcome {
            AuditOutcome::Denied | AuditOutcome::Error => {
                warn!(
                    target: "lake_broker::audit",
                    "protocol={} principal={} host={} client_id={} action={} resource={} outcome={} error_code={}",
                    event.protocol,
                    event.principal,
                    event.client_host,
                    event.client_id,
                    event.action,
                    event.resource,
                    event.outcome,
                    event.error_code
                );
            }
            AuditOutcome::Allowed => {
                info!(
                    target: "lake_broker::audit",
                    "protocol={} principal={} host={} client_id={} action={} resource={} outcome={} error_code={}",
                    event.protocol,
                    event.principal,
                    event.client_host,
                    event.client_id,
                    event.action,
                    event.resource,
                    event.outcome,
                    event.error_code
                );
            }
        }
    }
}

/// No-op audit sink.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopAuditSink;

impl AuditSink for NoopAuditSink {
    #[inline]
    fn is_enabled(&self) -> bool {
        false
    }

    fn record(&self, _event: AuditEvent) {}
}

/// Thread-safe in-memory audit capture sink for tests and programmatic inspection.
#[derive(Debug, Default)]
pub struct MemoryAuditSink {
    events: Mutex<Vec<AuditEvent>>,
}

impl MemoryAuditSink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> Vec<AuditEvent> {
        self.events.lock().clone()
    }

    pub fn clear(&self) {
        self.events.lock().clear();
    }
}

impl AuditSink for MemoryAuditSink {
    fn record(&self, event: AuditEvent) {
        self.events.lock().push(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn allow_anonymous_authenticator_enforces_flag_and_rejects_credentials() {
        let allow = AllowAnonymousAuthenticator::new(true);
        let p = allow
            .authenticate(ProtocolKind::Mqtt, &AuthCredentials::Anonymous, "127.0.0.1")
            .await
            .expect("anonymous allowed");
        assert!(p.is_anonymous());

        let creds = AuthCredentials::UserPassword {
            username: "alice".into(),
            password: b"secret".to_vec(),
        };
        assert_eq!(
            allow
                .authenticate(ProtocolKind::Mqtt, &creds, "127.0.0.1")
                .await,
            Err(AuthError::InvalidCredentials)
        );
        assert!(!format!("{creds:?}").contains("secret"));

        let deny = AllowAnonymousAuthenticator::new(false);
        assert_eq!(
            deny.authenticate(
                ProtocolKind::Kafka,
                &AuthCredentials::Anonymous,
                "127.0.0.1"
            )
            .await,
            Err(AuthError::AnonymousNotAllowed)
        );
    }

    #[tokio::test]
    async fn static_user_authenticator_validates_passwords() {
        let auth = StaticUserAuthenticator::new(false).with_user("device-1", b"p@ss-123".to_vec());
        let ok = auth
            .authenticate(
                ProtocolKind::Mqtt,
                &AuthCredentials::UserPassword {
                    username: "device-1".into(),
                    password: b"p@ss-123".to_vec(),
                },
                "10.0.0.1",
            )
            .await
            .expect("valid credentials");
        assert_eq!(ok, Principal::user("device-1"));

        let bad = auth
            .authenticate(
                ProtocolKind::Mqtt,
                &AuthCredentials::UserPassword {
                    username: "device-1".into(),
                    password: b"wrong".to_vec(),
                },
                "10.0.0.1",
            )
            .await;
        assert_eq!(bad, Err(AuthError::InvalidCredentials));
    }

    #[tokio::test]
    async fn static_acl_unifies_kafka_and_mqtt_topic_namespace() {
        let authz = StaticAclAuthorizer::new(
            true,
            vec![AclRule::deny(
                None::<String>,
                AclOperation::Write,
                AclResource::mqtt_topic("home/+/secret"),
            )],
        );
        let anon = Principal::anonymous();

        // Kafka dot-delimited topic normalizes to `home/room/secret` and hits the same deny rule.
        assert!(
            !authz
                .authorize(
                    &anon,
                    AclOperation::Write,
                    &AclResource::kafka_topic("home.room.secret")
                )
                .await
                .is_allowed()
        );
        assert!(
            !authz
                .authorize(
                    &anon,
                    AclOperation::Write,
                    &AclResource::mqtt_topic("home/room/secret")
                )
                .await
                .is_allowed()
        );
        // Reads on the same topic remain allowed.
        assert!(
            authz
                .authorize(
                    &anon,
                    AclOperation::Read,
                    &AclResource::kafka_topic("home.room.secret")
                )
                .await
                .is_allowed()
        );
        // Shared subscription filter overlaps `home/+/secret`.
        let sub_deny = StaticAclAuthorizer::new(
            true,
            vec![AclRule::deny(
                Some("user:alice"),
                AclOperation::Read,
                AclResource::mqtt_topic("home/#"),
            )],
        );
        assert!(
            !sub_deny
                .authorize(
                    &Principal::user("alice"),
                    AclOperation::Read,
                    &AclResource::mqtt_filter("$share/g1/home/room/temp"),
                )
                .await
                .is_allowed()
        );
    }
}
