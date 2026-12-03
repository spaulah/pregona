//! Credentials encrypted at rest with XChaCha20-Poly1305.
//!
//! The key is derived from `PREGONA_KEY` with SHA-256. Use a long random
//! value, for example the output of `openssl rand -base64 32`.

use crate::platform::Platform;
use crate::{CoreError, Result};
use chacha20poly1305::aead::{Aead, KeyInit, OsRng};
use chacha20poly1305::{AeadCore, XChaCha20Poly1305, XNonce};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;

pub const KEY_ENV: &str = "PREGONA_KEY";

/// The encryption key. Never printed.
pub struct SecretKey(chacha20poly1305::Key);

impl fmt::Debug for SecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretKey(<redacted>)")
    }
}

impl SecretKey {
    pub fn from_passphrase(passphrase: &str) -> Result<Self> {
        if passphrase.len() < 16 {
            return Err(CoreError::Secrets(format!(
                "{KEY_ENV} must be at least 16 characters; use a long random value"
            )));
        }
        let digest = Sha256::digest(passphrase.as_bytes());
        Ok(SecretKey(*chacha20poly1305::Key::from_slice(&digest)))
    }

    /// Read the key from `PREGONA_KEY`, if set.
    pub fn from_env() -> Result<Option<Self>> {
        match std::env::var(KEY_ENV) {
            Ok(v) if !v.is_empty() => Self::from_passphrase(&v).map(Some),
            _ => Ok(None),
        }
    }

    /// Encrypt credential fields. The platform is bound as associated data.
    pub fn seal(
        &self,
        platform: Platform,
        fields: &BTreeMap<String, String>,
    ) -> Result<(Vec<u8>, Vec<u8>)> {
        let plain = serde_json::to_vec(fields)
            .map_err(|e| CoreError::Secrets(format!("cannot encode credential: {e}")))?;
        let cipher = XChaCha20Poly1305::new(&self.0);
        let nonce = XChaCha20Poly1305::generate_nonce(&mut OsRng);
        let ct = cipher
            .encrypt(
                &nonce,
                chacha20poly1305::aead::Payload {
                    msg: &plain,
                    aad: platform.as_str().as_bytes(),
                },
            )
            .map_err(|_| CoreError::Secrets("encryption failed".into()))?;
        Ok((nonce.to_vec(), ct))
    }

    pub fn open(
        &self,
        platform: Platform,
        nonce: &[u8],
        ciphertext: &[u8],
    ) -> Result<BTreeMap<String, String>> {
        if nonce.len() != 24 {
            return Err(CoreError::Secrets("stored credential is corrupt".into()));
        }
        let cipher = XChaCha20Poly1305::new(&self.0);
        let plain = cipher
            .decrypt(
                XNonce::from_slice(nonce),
                chacha20poly1305::aead::Payload {
                    msg: ciphertext,
                    aad: platform.as_str().as_bytes(),
                },
            )
            .map_err(|_| {
                CoreError::Secrets(format!(
                    "cannot decrypt stored credential; is {KEY_ENV} the same key used by `auth add`?"
                ))
            })?;
        serde_json::from_slice(&plain)
            .map_err(|e| CoreError::Secrets(format!("stored credential is corrupt: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_wrong_key() {
        let k = SecretKey::from_passphrase("correct horse battery staple").unwrap();
        let mut f = BTreeMap::new();
        f.insert("token".to_string(), "t0k3n".to_string());
        let (n, c) = k.seal(Platform::Mastodon, &f).unwrap();
        assert_eq!(k.open(Platform::Mastodon, &n, &c).unwrap(), f);
        assert!(k.open(Platform::X, &n, &c).is_err());
        let other = SecretKey::from_passphrase("another long passphrase!").unwrap();
        assert!(other.open(Platform::Mastodon, &n, &c).is_err());
        assert!(SecretKey::from_passphrase("short").is_err());
    }
}
