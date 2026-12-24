//! Built-in default and static AuthN, AuthZ, and Audit providers.

use std::collections::HashMap;
use std::fmt;

use log::{info, warn};
use parking_lot::Mutex;

use crate::routing::{TopicFilter, parse_shared_subscription};

use super::{
    AclOperation, AclResource, AnonymousNotAllowedSnafu, AuditEvent, AuditOutcome, AuditSink,
    AuthCredentials, AuthError, AuthExchangeStep, Authenticator, Authorizer, AuthzDecision,
    EnhancedAuthSession, EnhancedAuthenticator, InvalidCredentialsSnafu, Principal, ProtocolKind,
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
                    AnonymousNotAllowedSnafu.fail()
                }
            }
            AuthCredentials::UserPassword { .. } => InvalidCredentialsSnafu.fail(),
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
                    AnonymousNotAllowedSnafu.fail()
                }
            }
            AuthCredentials::UserPassword { username, password } => {
                match self.users.get(username) {
                    Some(expected) if ct_eq(expected, password) => {
                        Ok(Principal::user(username.clone()))
                    }
                    _ => InvalidCredentialsSnafu.fail(),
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

/// Pure-Rust RFC 5802 / RFC 7677 `SCRAM-SHA-256` enhanced authenticator for MQTT 5.0 `AUTH`
/// (§4.12 / §4.12.1) with constant-time proof verification.
#[derive(Clone)]
pub struct ScramSha256Authenticator {
    users: HashMap<String, Vec<u8>>,
    iterations: u32,
}

impl Default for ScramSha256Authenticator {
    fn default() -> Self {
        Self::new()
    }
}

impl ScramSha256Authenticator {
    pub fn new() -> Self {
        Self {
            users: HashMap::new(),
            iterations: 4096,
        }
    }

    pub fn with_iterations(mut self, iterations: u32) -> Self {
        self.iterations = iterations.max(1);
        self
    }

    pub fn with_user(mut self, username: impl Into<String>, password: impl Into<Vec<u8>>) -> Self {
        self.users.insert(username.into(), password.into());
        self
    }

    /// Compute RFC 2104 HMAC-SHA-256.
    pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut block = [0u8; 64];
        if key.len() > 64 {
            let h = Sha256::digest(key);
            block[..32].copy_from_slice(&h);
        } else {
            block[..key.len()].copy_from_slice(key);
        }
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5Cu8; 64];
        for i in 0..64 {
            ipad[i] ^= block[i];
            opad[i] ^= block[i];
        }
        let mut inner = Sha256::new();
        inner.update(ipad);
        inner.update(msg);
        let inner_hash = inner.finalize();

        let mut outer = Sha256::new();
        outer.update(opad);
        outer.update(inner_hash);
        outer.finalize().into()
    }

    /// Compute RFC 2898 PBKDF2-HMAC-SHA-256 (32-byte key).
    pub fn pbkdf2_hmac_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
        let mut salt_block = Vec::with_capacity(salt.len() + 4);
        salt_block.extend_from_slice(salt);
        salt_block.extend_from_slice(&1u32.to_be_bytes());
        let mut u = Self::hmac_sha256(password, &salt_block);
        let mut out = u;
        for _ in 1..iterations {
            u = Self::hmac_sha256(password, &u);
            for (o, b) in out.iter_mut().zip(u.iter()) {
                *o ^= *b;
            }
        }
        out
    }
}

struct ScramSession {
    username: String,
    password: Vec<u8>,
    salt: Vec<u8>,
    iterations: u32,
    client_first_bare: String,
    server_first: String,
    combined_nonce: String,
    completed: bool,
}

#[async_trait::async_trait]
impl EnhancedAuthSession for ScramSession {
    async fn step(&mut self, client_data: Option<&[u8]>) -> Result<AuthExchangeStep, AuthError> {
        use base64::Engine;
        use sha2::{Digest, Sha256};

        if self.completed {
            return Ok(AuthExchangeStep::Fail {
                reason: "SCRAM exchange already finished".into(),
            });
        }
        let Some(raw) = client_data else {
            return Ok(AuthExchangeStep::Fail {
                reason: "missing client-final SCRAM data".into(),
            });
        };
        let Ok(msg) = std::str::from_utf8(raw) else {
            return Ok(AuthExchangeStep::Fail {
                reason: "invalid UTF-8 in SCRAM client-final".into(),
            });
        };
        let Some((without_proof, proof_b64)) = msg.rsplit_once(",p=") else {
            return Ok(AuthExchangeStep::Fail {
                reason: "missing proof attribute in SCRAM client-final".into(),
            });
        };
        // Verify combined nonce matches.
        let mut nonce_ok = false;
        for part in without_proof.split(',') {
            if let Some(r) = part.strip_prefix("r=") {
                nonce_ok = r == self.combined_nonce;
            }
        }
        if !nonce_ok {
            return Ok(AuthExchangeStep::Fail {
                reason: "SCRAM nonce mismatch".into(),
            });
        }
        let Ok(client_proof) = base64::engine::general_purpose::STANDARD.decode(proof_b64) else {
            return Ok(AuthExchangeStep::Fail {
                reason: "invalid base64 SCRAM proof".into(),
            });
        };
        if client_proof.len() != 32 {
            return Ok(AuthExchangeStep::Fail {
                reason: "invalid SCRAM proof length".into(),
            });
        }

        let salted = ScramSha256Authenticator::pbkdf2_hmac_sha256(
            &self.password,
            &self.salt,
            self.iterations,
        );
        let client_key = ScramSha256Authenticator::hmac_sha256(&salted, b"Client Key");
        let stored_key: [u8; 32] = Sha256::digest(client_key).into();
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, without_proof
        );
        let client_sig =
            ScramSha256Authenticator::hmac_sha256(&stored_key, auth_message.as_bytes());
        let mut recovered_key = [0u8; 32];
        for i in 0..32 {
            recovered_key[i] = client_proof[i] ^ client_sig[i];
        }
        let recovered_stored: [u8; 32] = Sha256::digest(recovered_key).into();
        self.completed = true;
        if !ct_eq(&recovered_stored, &stored_key) {
            return Ok(AuthExchangeStep::Fail {
                reason: "SCRAM-SHA-256 verification failed".into(),
            });
        }

        let server_key = ScramSha256Authenticator::hmac_sha256(&salted, b"Server Key");
        let server_sig =
            ScramSha256Authenticator::hmac_sha256(&server_key, auth_message.as_bytes());
        let server_final = format!(
            "v={}",
            base64::engine::general_purpose::STANDARD.encode(server_sig)
        );
        Ok(AuthExchangeStep::Success {
            principal: Principal::user(self.username.clone()),
            final_data: Some(server_final.into_bytes()),
        })
    }
}

#[async_trait::async_trait]
impl EnhancedAuthenticator for ScramSha256Authenticator {
    fn supports_method(&self, method: &str) -> bool {
        method.eq_ignore_ascii_case("SCRAM-SHA-256")
    }

    async fn start(
        &self,
        method: &str,
        client_data: Option<&[u8]>,
        _client_host: &str,
    ) -> Result<(Box<dyn EnhancedAuthSession>, AuthExchangeStep), AuthError> {
        use base64::Engine;

        if !self.supports_method(method) {
            return InvalidCredentialsSnafu.fail();
        }
        let Some(raw) = client_data else {
            return InvalidCredentialsSnafu.fail();
        };
        let msg = std::str::from_utf8(raw).map_err(|_| InvalidCredentialsSnafu.build())?;
        // Strip GS2 header (`n,,`, `y,,`, etc.)
        let mut parts = msg.splitn(3, ',');
        let _gs2 = parts
            .next()
            .ok_or_else(|| InvalidCredentialsSnafu.build())?;
        let _authzid = parts
            .next()
            .ok_or_else(|| InvalidCredentialsSnafu.build())?;
        let client_first_bare = parts
            .next()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| InvalidCredentialsSnafu.build())?;

        let mut username: Option<String> = None;
        let mut client_nonce: Option<String> = None;
        for attr in client_first_bare.split(',') {
            if let Some(u) = attr.strip_prefix("n=") {
                username = Some(u.replace("=2C", ",").replace("=3D", "="));
            } else if let Some(r) = attr.strip_prefix("r=") {
                client_nonce = Some(r.to_string());
            }
        }
        let (Some(username), Some(client_nonce)) = (username, client_nonce) else {
            return InvalidCredentialsSnafu.fail();
        };
        let Some(password) = self.users.get(&username).cloned() else {
            return InvalidCredentialsSnafu.fail();
        };

        let server_nonce = uuid::Uuid::new_v4().simple().to_string();
        let combined_nonce = format!("{client_nonce}{server_nonce}");
        let salt = uuid::Uuid::new_v4().as_bytes().to_vec();
        let salt_b64 = base64::engine::general_purpose::STANDARD.encode(&salt);
        let server_first = format!("r={combined_nonce},s={salt_b64},i={}", self.iterations);
        let session = ScramSession {
            username,
            password,
            salt,
            iterations: self.iterations,
            client_first_bare: client_first_bare.to_string(),
            server_first: server_first.clone(),
            combined_nonce,
            completed: false,
        };
        Ok((
            Box::new(session),
            AuthExchangeStep::Continue {
                data: server_first.into_bytes(),
            },
        ))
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
        assert!(matches!(
            allow
                .authenticate(ProtocolKind::Mqtt, &creds, "127.0.0.1")
                .await,
            Err(AuthError::InvalidCredentials { .. })
        ));
        assert!(!format!("{creds:?}").contains("secret"));

        let deny = AllowAnonymousAuthenticator::new(false);
        assert!(matches!(
            deny.authenticate(
                ProtocolKind::Kafka,
                &AuthCredentials::Anonymous,
                "127.0.0.1"
            )
            .await,
            Err(AuthError::AnonymousNotAllowed { .. })
        ));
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
        assert!(matches!(bad, Err(AuthError::InvalidCredentials { .. })));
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
