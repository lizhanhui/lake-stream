use std::env;

use aws_lc_rs::hmac;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::{Error, Result, SqsConfig};

struct SigningKey {
    id: [u8; 8],
    key: hmac::Key,
}

pub(super) struct Keyring(Vec<SigningKey>);
impl Keyring {
    fn new(keys: &[String]) -> Self {
        Self(
            keys.iter()
                .map(|key| SigningKey {
                    id: Sha256::digest(key.as_bytes())[..8].try_into().unwrap(),
                    key: hmac::Key::new(hmac::HMAC_SHA256, key.as_bytes()),
                })
                .collect(),
        )
    }
    pub fn issue(&self, scope: &[u8], data: &impl Serialize) -> Result<String> {
        let active = &self.0[0];
        let mut bytes = vec![1];
        bytes.extend_from_slice(&active.id);
        serde_json::to_writer(&mut bytes, data).map_err(|_| Error::InternalFailure)?;
        let tag = hmac::sign(&active.key, &[scope, &bytes].concat());
        bytes.extend_from_slice(tag.as_ref());
        let encoded = URL_SAFE_NO_PAD.encode(bytes);
        if encoded.len() > 1024 {
            return Err(Error::InternalFailure);
        }
        Ok(encoded)
    }
    pub fn verify<T: DeserializeOwned>(&self, scope: &[u8], token: &str) -> Option<T> {
        if token.len() > 1024 {
            return None;
        }
        let raw = URL_SAFE_NO_PAD.decode(token).ok()?;
        if raw.len() < 42 || raw[0] != 1 {
            return None;
        }
        let (data, tag) = raw.split_at(raw.len() - 32);
        let key = self.0.iter().find(|k| k.id == data[1..9])?;
        hmac::verify(&key.key, &[scope, data].concat(), tag).ok()?;
        serde_json::from_slice(&data[9..]).ok()
    }
}
pub(crate) struct Tokens {
    pub(super) receipt: Keyring,
    pub(super) pagination: Keyring,
}
impl Tokens {
    pub(crate) fn load(c: &SqsConfig) -> Result<Self> {
        let mut seen = Vec::new();
        let mut load = |active: &str, previous: &[String]| {
            let start = seen.len();
            for name in std::iter::once(active).chain(previous.iter().map(String::as_str)) {
                let secret = env::var(name).map_err(|_| Error::InvalidSecurity)?;
                if secret.len() < 32
                    || seen.contains(&secret)
                    || c.identities
                        .iter()
                        .any(|id| env::var(&id.secret_key_env).as_ref() == Ok(&secret))
                {
                    return Err(Error::InvalidSecurity);
                }
                seen.push(secret);
            }
            Ok(Keyring::new(&seen[start..]))
        };
        Ok(Self {
            receipt: load(&c.receipt_key_env, &c.previous_receipt_key_envs)?,
            pagination: load(&c.pagination_key_env, &c.previous_pagination_key_envs)?,
        })
    }
    #[cfg(test)]
    pub(super) fn test() -> Self {
        Self {
            receipt: Keyring::new(&["a".repeat(32)]),
            pagination: Keyring::new(&["b".repeat(32)]),
        }
    }
}
