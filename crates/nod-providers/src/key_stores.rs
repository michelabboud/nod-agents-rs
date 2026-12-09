//! Credential key stores (port of `src/providers/*/key-store.ts`).
//!
//! Phase 0 implements the environment store only. Key decoding/validation
//! (length checks against the Vault key format) and the filesystem +
//! platform-keychain stores arrive with the Vault port in Phase 2–3;
//! until then this store returns the configured bytes verbatim so the
//! composition root can be wired and tested end to end.

use nod_ports::{CredentialKeyStore, KeyStoreError};

/// Key store backed by a single environment-derived value.
#[derive(Debug, Clone)]
pub struct EnvironmentKeyStore {
    id: String,
    /// `None` when the variable is unset or empty (not configured).
    key: Option<Vec<u8>>,
}

impl EnvironmentKeyStore {
    pub fn new(id: impl Into<String>, value: Option<&str>) -> Self {
        let key = value
            .map(str::as_bytes)
            .filter(|bytes| !bytes.is_empty())
            .map(<[u8]>::to_vec);
        Self { id: id.into(), key }
    }
}

impl CredentialKeyStore for EnvironmentKeyStore {
    fn id(&self) -> &str {
        &self.id
    }

    fn configured(&self) -> bool {
        self.key.is_some()
    }

    fn get_key(&self) -> Result<Vec<u8>, KeyStoreError> {
        self.key
            .clone()
            .ok_or_else(|| KeyStoreError::NotConfigured {
                id: self.id.clone(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unset_or_empty_value_is_not_configured() {
        for value in [None, Some("")] {
            let store = EnvironmentKeyStore::new("environment", value);
            assert!(!store.configured());
            assert_eq!(
                store.get_key(),
                Err(KeyStoreError::NotConfigured {
                    id: "environment".to_string()
                })
            );
        }
    }

    #[test]
    fn configured_value_round_trips() {
        let store = EnvironmentKeyStore::new("environment", Some("test-key-bytes"));
        assert!(store.configured());
        assert_eq!(store.get_key().unwrap(), b"test-key-bytes");
    }
}
