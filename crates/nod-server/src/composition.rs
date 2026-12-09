//! Composition root: the only module that reads environment configuration.
//!
//! Mirrors the upstream rule that `src/server/composition.ts` (plus the
//! `.env` loader) is the sole place selecting providers and reading
//! `process.env`. Everything downstream receives a typed [`Config`].

use std::collections::BTreeMap;
use std::path::PathBuf;

use nod_shared::Configuration;
use thiserror::Error;

const KNOWN_KEYS: &[&str] = &[
    "PORT",
    "NOD_HOST",
    "DATABASE_URL",
    "DATABASE_POOL_MAX",
    "NOD_VAULT_KEY",
    "NOD_DATA_ROOT",
    "NOD_WEB_ROOT",
    "NOD_ENVIRONMENT",
    "NODE_ENV",
];

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub database_url: Option<String>,
    pub pool_max: u32,
    pub vault_key_env: Option<String>,
    pub data_root: PathBuf,
    pub web_root: PathBuf,
    pub configuration: Configuration,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid {key}={value:?}: {reason}")]
    InvalidValue {
        key: String,
        value: String,
        reason: String,
    },
}

fn invalid(key: &str, value: &str, reason: &str) -> ConfigError {
    ConfigError::InvalidValue {
        key: key.to_string(),
        value: value.to_string(),
        reason: reason.to_string(),
    }
}

/// Port of upstream `poolSize`: unset means the fallback; anything else
/// must be a positive whole number.
pub fn parse_pool_max(value: Option<&str>, fallback: u32) -> Result<u32, ConfigError> {
    match value {
        None => Ok(fallback),
        Some(raw) => {
            let parsed: i64 = raw.trim().parse().map_err(|_| {
                invalid("DATABASE_POOL_MAX", raw, "must be a positive whole number")
            })?;
            if parsed < 1 {
                return Err(invalid(
                    "DATABASE_POOL_MAX",
                    raw,
                    "must be a positive whole number",
                ));
            }
            u32::try_from(parsed)
                .map_err(|_| invalid("DATABASE_POOL_MAX", raw, "must be a positive whole number"))
        }
    }
}

impl Config {
    /// Load `.env` (if present) and build the configuration from the
    /// process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        let _ = dotenvy::dotenv();
        let pairs = KNOWN_KEYS
            .iter()
            .filter_map(|key| {
                std::env::var(key)
                    .ok()
                    .map(|value| (key.to_string(), value))
            })
            .collect::<BTreeMap<_, _>>();
        Self::from_pairs(&pairs)
    }

    /// Build from an explicit key/value map (tests, desktop launcher).
    pub fn from_pairs(pairs: &BTreeMap<String, String>) -> Result<Self, ConfigError> {
        let get = |key: &str| pairs.get(key).map(String::as_str);

        let port = match get("PORT") {
            None => 4310,
            Some(raw) => raw
                .trim()
                .parse::<u16>()
                .map_err(|_| invalid("PORT", raw, "must be a port number between 0 and 65535"))?,
        };
        let pool_max = parse_pool_max(get("DATABASE_POOL_MAX"), 12)?;

        let conversation_reset_enabled = get("NOD_ENVIRONMENT").unwrap_or("development")
            == "development"
            && get("NODE_ENV") != Some("production");

        Ok(Self {
            host: get("NOD_HOST").unwrap_or("127.0.0.1").to_string(),
            port,
            database_url: get("DATABASE_URL")
                .filter(|v| !v.trim().is_empty())
                .map(str::to_string),
            pool_max,
            vault_key_env: get("NOD_VAULT_KEY")
                .filter(|v| !v.is_empty())
                .map(str::to_string),
            data_root: PathBuf::from(get("NOD_DATA_ROOT").unwrap_or(".local")),
            web_root: PathBuf::from(get("NOD_WEB_ROOT").unwrap_or("dist/web")),
            configuration: Configuration {
                conversation_reset_enabled,
                ..Configuration::default()
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn defaults_match_upstream_local_development() {
        let config = Config::from_pairs(&pairs(&[])).unwrap();
        assert_eq!(config.host, "127.0.0.1");
        assert_eq!(config.port, 4310);
        assert_eq!(config.pool_max, 12);
        assert!(config.database_url.is_none());
        assert!(config.configuration.conversation_reset_enabled);
    }

    #[test]
    fn production_disables_conversation_reset() {
        let config = Config::from_pairs(&pairs(&[("NODE_ENV", "production")])).unwrap();
        assert!(!config.configuration.conversation_reset_enabled);
    }

    #[test]
    fn invalid_pool_max_names_key_value_and_reason() {
        let error = Config::from_pairs(&pairs(&[("DATABASE_POOL_MAX", "0")])).unwrap_err();
        assert_eq!(
            error,
            ConfigError::InvalidValue {
                key: "DATABASE_POOL_MAX".to_string(),
                value: "0".to_string(),
                reason: "must be a positive whole number".to_string(),
            }
        );
    }

    #[test]
    fn invalid_port_is_rejected_with_cause() {
        let error = Config::from_pairs(&pairs(&[("PORT", "not-a-port")])).unwrap_err();
        assert!(error.to_string().contains("PORT"));
        assert!(error.to_string().contains("not-a-port"));
    }
}
