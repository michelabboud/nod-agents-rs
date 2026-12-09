//! Port of `src/ports/key-store.ts`: where the Vault master key comes from.

use thiserror::Error;

/// Source of the Vault encryption key. Implementations live in
/// `nod-providers` (environment, file, platform keychain); the server's
/// composition root selects exactly one, as upstream does.
pub trait CredentialKeyStore: Send + Sync {
    /// Stable identifier, e.g. `environment`, `filesystem`, `keychain`.
    fn id(&self) -> &str;
    /// Whether a key is configured at all. A configured-but-invalid key
    /// is an error from `get_key`, never a silent fallback.
    fn configured(&self) -> bool;
    /// The raw key bytes. Callers must treat the value as a secret:
    /// it is never serialised into prompts, logs or API responses.
    fn get_key(&self) -> Result<Vec<u8>, KeyStoreError>;
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum KeyStoreError {
    #[error("credential key store '{id}' has no key configured")]
    NotConfigured { id: String },
    #[error("credential key store '{id}' provided an invalid key: {reason}")]
    InvalidKey { id: String, reason: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FixedStore(Vec<u8>);

    impl CredentialKeyStore for FixedStore {
        fn id(&self) -> &str {
            "fixed-test"
        }
        fn configured(&self) -> bool {
            !self.0.is_empty()
        }
        fn get_key(&self) -> Result<Vec<u8>, KeyStoreError> {
            if self.0.is_empty() {
                return Err(KeyStoreError::NotConfigured {
                    id: self.id().to_string(),
                });
            }
            Ok(self.0.clone())
        }
    }

    #[test]
    fn empty_store_reports_not_configured_with_its_id() {
        let store = FixedStore(Vec::new());
        assert!(!store.configured());
        assert_eq!(
            store.get_key(),
            Err(KeyStoreError::NotConfigured {
                id: "fixed-test".to_string()
            })
        );
    }
}
