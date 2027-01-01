//! Local SigV4 authentication for header-signed SQS requests.
//!
//! scratchstack-aws-signature 0.11.4 exposes an async verifier but traces canonical
//! requests via log (including query values and session tokens). Instead, use the
//! official AWS SDK for all canonicalization, key derivation and signing under a
//! scoped, disabled trace subscriber. The SDK signer is *not* a verifier: enforce
//! the server's header, payload, authority, scope and validity rules here, then
//! compare the signature in constant time. See tests for independent SDK vectors.

use std::collections::{HashMap, HashSet};
use std::env;
use std::fmt::Write;
use std::sync::{Arc, RwLock};
use std::time::{Duration, UNIX_EPOCH};

use aws_credential_types::Credentials;
use aws_lc_rs::hmac;
use aws_sigv4::http_request::{SignableBody, SignableRequest, SigningSettings, sign};
use aws_sigv4::sign::v4;
use chrono::NaiveDateTime;
use http::{HeaderMap, Method, Uri};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;
use tracing::dispatcher::{self, Dispatch};
use url::form_urlencoded;

use crate::{Error, PolicyProvider, PolicyRequest, Result, SqsConfig};

#[cfg(test)]
mod tests;

const INVALID: Error = Error::InvalidSignatureException;
const MAX_SKEW_MS: u64 = 15 * 60 * 1000;
const MAX_CACHED_SIGNING_KEYS: usize = 256;

pub(crate) struct Auth {
    authority: String,
    region: String,
    keys: HashMap<String, (Credentials, Identity)>,
    accounts: HashMap<String, Arc<AccountLimits>>,
    signing_keys: RwLock<HashMap<(String, [u8; 8]), hmac::Key>>,
}

// A single account may use at most half of each broker pool, including
// during signing-key rotation. Allocate only for configured accounts.
pub(crate) struct AccountLimits {
    pub(crate) active: Semaphore,
    pub(crate) parked: Semaphore,
    pub(crate) inbound: Semaphore,
    pub(crate) outbound: Arc<Semaphore>,
}

impl AccountLimits {
    fn from_config(config: &SqsConfig) -> Self {
        Self {
            active: Semaphore::new((config.max_active_requests / 2).max(1)),
            parked: Semaphore::new(crate::PARKED / 2),
            inbound: Semaphore::new(crate::INBOUND / 2),
            outbound: Arc::new(Semaphore::new((config.max_outbound_bytes / 2).max(1))),
        }
    }
}

pub(crate) struct Identity {
    pub(crate) limits: Arc<AccountLimits>,
    pub(crate) account: String,
    pub(crate) principal: String,
    actions: HashSet<String>,
    queue_prefix: String,
    not_before_ms: u64,
    pub(crate) expires_at_ms: u64,
}

impl Identity {
    pub(crate) fn valid(&self, now_ms: u64) -> bool {
        (self.not_before_ms..self.expires_at_ms).contains(&now_ms)
    }

    pub(crate) fn allows(
        &self,
        provider: &dyn PolicyProvider,
        region: &str,
        action: &str,
        queue: Option<&str>,
    ) -> bool {
        let grant = match action {
            "SendMessageBatch" => "SendMessage",
            "ChangeMessageVisibilityBatch" => "ChangeMessageVisibility",
            "DeleteMessageBatch" => "DeleteMessage",
            _ => action,
        };
        let in_scope = match queue {
            Some(name) => name.starts_with(&self.queue_prefix),
            None => grant == "ListQueues",
        };
        if !in_scope || !self.actions.contains(grant) {
            return false;
        }
        let request = PolicyRequest {
            account: &self.account,
            principal: &self.principal,
            region,
            action: grant,
            queue,
        };
        provider.allows(&request)
    }
}

impl Auth {
    pub(crate) fn new(config: &SqsConfig) -> Result<Self> {
        Self::load(config, |name| env::var(name).ok())
    }

    pub(crate) fn load(config: &SqsConfig, read: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let invalid = Error::InvalidSecurity;
        let origin: Uri = config.origin.parse().map_err(|_| invalid)?;
        let authority = origin.authority().ok_or(invalid)?.to_string();
        if config.identities.is_empty() || config.region.is_empty() || authority.contains('@') {
            return Err(invalid);
        }
        let mut refs = HashSet::new();
        refs.insert(config.receipt_key_env.as_str());
        if !refs.insert(config.pagination_key_env.as_str()) {
            return Err(invalid);
        }
        // An access ID selects a principal but is not part of the SigV4 string to sign.
        let mut signing_secrets = HashSet::new();
        let mut keys = HashMap::new();
        let mut limits: HashMap<&str, Arc<AccountLimits>> = HashMap::new();
        for entry in &config.identities {
            for name in [
                Some(&entry.access_key_env),
                Some(&entry.secret_key_env),
                entry.token_env.as_ref(),
            ]
            .into_iter()
            .flatten()
            {
                if name.is_empty() || name.contains(['=', '\0']) || !refs.insert(name.as_str()) {
                    return Err(invalid);
                }
            }
            let access = read(&entry.access_key_env).ok_or(invalid)?;
            let secret = read(&entry.secret_key_env).ok_or(invalid)?;
            let token = entry
                .token_env
                .as_ref()
                .map(|name| read(name).ok_or(invalid))
                .transpose()?;
            let not_before_ms = entry.not_before_ms.unwrap_or(0);
            let expires_at_ms = entry.expires_at_ms.unwrap_or(u64::MAX);
            if access.is_empty()
                || !access
                    .bytes()
                    .all(|b| b.is_ascii_graphic() && b != b'/' && b != b',')
                || secret.len() < 32
                || secret.trim() != secret
                || !signing_secrets.insert(Sha256::digest(&secret))
                || token
                    .as_ref()
                    .is_some_and(|v| v.is_empty() || !v.bytes().all(|b| b.is_ascii_graphic()))
                || entry.account.len() != 12
                || !entry.account.bytes().all(|b| b.is_ascii_digit())
                || entry.principal.trim().is_empty()
                || not_before_ms >= expires_at_ms
                || entry
                    .actions
                    .iter()
                    .any(|a| a.is_empty() || !a.bytes().all(|b| b.is_ascii_alphabetic()))
            {
                return Err(invalid);
            }
            let credentials = Credentials::new(access.clone(), secret, token, None, "sqs-local");
            let identity = Identity {
                limits: limits
                    .entry(&entry.account)
                    .or_insert_with(|| Arc::new(AccountLimits::from_config(config)))
                    .clone(),
                account: entry.account.clone(),
                principal: entry.principal.clone(),
                actions: entry.actions.iter().cloned().collect(),
                queue_prefix: entry.queue_prefix.clone(),
                not_before_ms,
                expires_at_ms,
            };
            if keys.insert(access, (credentials, identity)).is_some() {
                return Err(invalid);
            }
        }
        let accounts: HashMap<String, Arc<AccountLimits>> =
            limits.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
        Ok(Self {
            authority,
            region: config.region.clone(),
            keys,
            accounts,
            signing_keys: RwLock::default(),
        })
    }

    pub(crate) fn account_limits(&self, account: &str) -> Option<Arc<AccountLimits>> {
        self.accounts.get(account).cloned()
    }

    fn signing_key(&self, access: &str, secret: &str, day: [u8; 8]) -> hmac::Key {
        if let Some(key) = self
            .signing_keys
            .read()
            .unwrap()
            .get(&(access.to_owned(), day))
        {
            return key.clone();
        }
        let mut init = Vec::with_capacity(4 + secret.len());
        init.extend_from_slice(b"AWS4");
        init.extend_from_slice(secret.as_bytes());
        let k_date = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &init), &day);
        let k_region = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, k_date.as_ref()),
            self.region.as_bytes(),
        );
        let k_service = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, k_region.as_ref()),
            b"sqs",
        );
        let k_signing = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, k_service.as_ref()),
            b"aws4_request",
        );
        let derived = hmac::Key::new(hmac::HMAC_SHA256, k_signing.as_ref());
        let mut cache = self.signing_keys.write().unwrap();
        if cache.len() >= MAX_CACHED_SIGNING_KEYS {
            cache.clear();
        }
        cache.insert((access.to_owned(), day), derived.clone());
        derived
    }

    #[allow(clippy::too_many_arguments)]
    fn fast_signature(
        &self,
        method: &Method,
        path: &str,
        date: &str,
        auth: &Authorization<'_>,
        signed: &[(&str, &str)],
        body_hash: &str,
        credentials: &Credentials,
    ) -> [u8; 64] {
        let mut canonical = String::with_capacity(256 + path.len() + auth.names.len());
        canonical.push_str(method.as_str());
        canonical.push('\n');
        canonical.push_str(path);
        canonical.push_str("\n\n");
        for &(name, value) in signed {
            canonical.push_str(name);
            canonical.push(':');
            push_trimmed_collapsed(&mut canonical, value);
            canonical.push('\n');
        }
        canonical.push('\n');
        canonical.push_str(auth.names);
        canonical.push('\n');
        canonical.push_str(body_hash);

        let canonical_hash = hex_encode_32(&Sha256::digest(canonical.as_bytes()).into());
        let day_bytes: [u8; 8] = date.as_bytes()[..8].try_into().unwrap();
        let mut string_to_sign = String::with_capacity(140 + self.region.len());
        string_to_sign.push_str("AWS4-HMAC-SHA256\n");
        string_to_sign.push_str(date);
        string_to_sign.push('\n');
        string_to_sign.push_str(&date[..8]);
        string_to_sign.push('/');
        string_to_sign.push_str(&self.region);
        string_to_sign.push_str("/sqs/aws4_request\n");
        string_to_sign.push_str(std::str::from_utf8(&canonical_hash).unwrap());

        let key = self.signing_key(auth.access, credentials.secret_access_key(), day_bytes);
        let tag = hmac::sign(&key, string_to_sign.as_bytes());
        hex_encode_32(tag.as_ref().try_into().unwrap())
    }

    pub(crate) fn ready(&self, now_ms: u64) -> bool {
        self.keys.values().any(|(_, id)| id.valid(now_ms))
    }

    pub(crate) fn verify(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        body: &[u8],
        now_ms: u64,
    ) -> Result<&Identity> {
        let raw = single(headers, "authorization")?.ok_or(Error::MissingAuthenticationToken)?;
        let date = single(headers, "x-amz-date")?.ok_or(INVALID)?;
        let signed_ms = parse_date(date, now_ms)?;
        let auth = Authorization::parse(raw, &date[..8], &self.region)?;
        let (credentials, identity) = self
            .keys
            .get(auth.access)
            .ok_or(Error::InvalidClientTokenId)?;
        if !identity.valid(now_ms) || !identity.valid(signed_ms) {
            return Err(Error::InvalidClientTokenId);
        }
        match (
            credentials.session_token(),
            single(headers, "x-amz-security-token")?,
        ) {
            (None, None) => (),
            (Some(a), Some(b)) if bool::from(a.as_bytes().ct_eq(b.as_bytes())) => (),
            _ => return Err(Error::InvalidClientTokenId),
        }
        let host = single(headers, "host")?.ok_or(INVALID)?;
        if !host.eq_ignore_ascii_case(&self.authority)
            || uri.authority().is_some()
            || uri.scheme().is_some()
        {
            return Err(Error::InvalidAddress);
        }
        // Don't let a signer-normalized path address a different resource. Only
        // origin-form request targets and header-based authentication are supported.
        if !uri.path().starts_with('/')
            || uri.path().contains('%')
            || uri.path().contains("//")
            || uri.path().split('/').any(|s| matches!(s, "." | ".."))
            || uri.query().is_some_and(|q| {
                form_urlencoded::parse(q.as_bytes()).any(|(key, _)| {
                    key.get(..6)
                        .is_some_and(|s| s.eq_ignore_ascii_case("x-amz-"))
                })
            })
        {
            return Err(INVALID);
        }
        let signed = auth.headers(headers)?;
        let mut hash = String::with_capacity(64);
        for byte in Sha256::digest(body) {
            write!(hash, "{byte:02x}").expect("writing to a String cannot fail");
        }
        if single(headers, "x-amz-content-sha256")?.is_some_and(|value| value != hash) {
            return Err(INVALID);
        }
        // Fast path for standard origin-form requests without query strings and with
        // RFC 3986 unreserved path characters: uses the cached daily HMAC-SHA256 signing key.
        let path = uri.path();
        if uri.query().is_none()
            && path
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.' | b'~'))
        {
            let expected =
                self.fast_signature(method, path, date, &auth, &signed, &hash, credentials);
            if !bool::from(expected.ct_eq(auth.signature.as_bytes())) {
                return Err(INVALID);
            }
            return Ok(identity);
        }
        let request = SignableRequest::new(
            method.as_str(),
            uri.to_string(),
            signed.into_iter(),
            SignableBody::Precomputed(hash),
        )
        .map_err(|_| INVALID)?;
        let signing_identity = credentials.clone().into();
        let mut settings = SigningSettings::default();
        // The verified SignedHeaders list is authoritative, not the SDK's client defaults.
        settings.excluded_headers = None;
        let params = v4::SigningParams::builder()
            .identity(&signing_identity)
            .region(&self.region)
            .name("sqs")
            .time(UNIX_EPOCH + Duration::from_millis(signed_ms))
            .settings(settings)
            .build()
            .map_err(|_| Error::InternalFailure)?
            .into();
        let output = dispatcher::with_default(&Dispatch::none(), || sign(request, &params))
            .map_err(|_| INVALID)?;
        if !bool::from(
            output
                .signature()
                .as_bytes()
                .ct_eq(auth.signature.as_bytes()),
        ) {
            return Err(INVALID);
        }
        Ok(identity)
    }
}

fn push_trimmed_collapsed(out: &mut String, raw: &str) {
    let trimmed = raw.trim();
    let mut prev_space = false;
    for ch in trimmed.chars() {
        if ch == ' ' || ch == '\t' {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
}

fn hex_encode_32(bytes: &[u8; 32]) -> [u8; 64] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = [0u8; 64];
    for (i, &b) in bytes.iter().enumerate() {
        out[i * 2] = HEX[(b >> 4) as usize];
        out[i * 2 + 1] = HEX[(b & 0x0f) as usize];
    }
    out
}

fn single<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>> {
    let mut values = headers.get_all(name).iter();
    let first = values.next();
    if values.next().is_some() {
        return Err(INVALID);
    }
    first
        .map(|value| value.to_str().map_err(|_| INVALID))
        .transpose()
}

fn parse_date(date: &str, now_ms: u64) -> Result<u64> {
    if date.len() != 16 || !date.is_ascii() || &date[13..15] > "59" {
        return Err(INVALID);
    }
    let time = NaiveDateTime::parse_from_str(date, "%Y%m%dT%H%M%SZ").map_err(|_| INVALID)?;
    let ms = u64::try_from(time.and_utc().timestamp_millis()).map_err(|_| Error::RequestExpired)?;
    if ms.abs_diff(now_ms) > MAX_SKEW_MS {
        return Err(Error::RequestExpired);
    }
    Ok(ms)
}

struct Authorization<'a> {
    access: &'a str,
    names: &'a str,
    signature: &'a str,
}

impl<'a> Authorization<'a> {
    fn parse(raw: &'a str, date: &str, region: &str) -> Result<Self> {
        let mut fields = raw
            .strip_prefix("AWS4-HMAC-SHA256 ")
            .ok_or(INVALID)?
            .split(',')
            .map(str::trim);
        let credential = fields
            .next()
            .and_then(|f| f.strip_prefix("Credential="))
            .ok_or(INVALID)?;
        let (access, scope) = credential.split_once('/').ok_or(INVALID)?;
        let names = fields
            .next()
            .and_then(|f| f.strip_prefix("SignedHeaders="))
            .ok_or(INVALID)?;
        let signature = fields
            .next()
            .and_then(|f| f.strip_prefix("Signature="))
            .ok_or(INVALID)?;
        if fields.next().is_some()
            || scope != format!("{date}/{region}/sqs/aws4_request")
            || signature.len() != 64
        {
            return Err(INVALID);
        }
        Ok(Self {
            access,
            names,
            signature,
        })
    }

    fn headers<'b>(&self, headers: &'b HeaderMap) -> Result<Vec<(&'a str, &'b str)>> {
        let mut signed = Vec::new();
        let mut previous = "";
        for name in self.names.split(';') {
            if name <= previous
                || name == "authorization"
                || name.bytes().any(|b| b.is_ascii_uppercase())
            {
                return Err(INVALID);
            }
            signed.push((name, single(headers, name)?.ok_or(INVALID)?));
            previous = name;
        }
        for name in [
            "host",
            "x-amz-date",
            "content-type",
            "x-amz-target",
            "x-amz-content-sha256",
            "x-amz-security-token",
        ] {
            if headers.contains_key(name)
                && signed.binary_search_by_key(&name, |&(key, _)| key).is_err()
            {
                return Err(INVALID);
            }
        }
        Ok(signed)
    }
}
