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
    "NOD_DESKTOP",
    "NOD_DESKTOP_OWNER_ID",
    "NOD_DESKTOP_AUTH_TOKEN",
    "NOD_AUTH_TOKEN",
    "NOD_PUBLIC_URL",
    "NOD_BURST_COALESCE_MS",
    "NOD_PRIVACY_NOTICE_FILE",
    "NOD_DISABLE_RATE_LIMIT",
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
    /// Owner scope for every query/route. `local-development` outside
    /// desktop mode, exactly as upstream `config.ts` derives it.
    pub owner_id: String,
    pub desktop: bool,
    pub desktop_token: Option<String>,
    pub auth_token: Option<String>,
    pub public_url: Option<String>,
    /// Chat burst-coalescing window (upstream: 900 ms, env-capped 5 s).
    pub burst_coalesce_ms: u64,
    /// Public privacy notice loaded from `NOD_PRIVACY_NOTICE_FILE`.
    pub privacy_notice: Option<String>,
    /// Test/deployment switch mirroring upstream `rateLimit: false`.
    pub disable_rate_limit: bool,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid {key}={value:?}: {reason}")]
    InvalidValue {
        key: String,
        value: String,
        reason: String,
    },
    #[error("invalid {key}: {reason}")]
    InvalidSensitiveValue {
        key: &'static str,
        reason: &'static str,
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
        let mut config = Self::from_pairs(&pairs)?;
        config.privacy_notice = load_privacy_notice(pairs.get("NOD_PRIVACY_NOTICE_FILE"))?;
        Ok(config)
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

        let desktop = get("NOD_DESKTOP") == Some("true");
        let owner_id = if desktop {
            let raw = get("NOD_DESKTOP_OWNER_ID").unwrap_or("");
            uuid::Uuid::parse_str(raw)
                .map_err(|_| {
                    invalid(
                        "NOD_DESKTOP_OWNER_ID",
                        raw,
                        "must be a UUID in desktop mode",
                    )
                })?
                .to_string()
        } else {
            "local-development".to_string()
        };
        let desktop_token = get("NOD_DESKTOP_AUTH_TOKEN").map(str::to_string);
        if desktop && !desktop_token.as_deref().is_some_and(valid_token_shape) {
            return Err(ConfigError::InvalidSensitiveValue {
                key: "NOD_DESKTOP_AUTH_TOKEN",
                reason: "must be at least 43 characters of [A-Za-z0-9_-] in desktop mode",
            });
        }
        let auth_token = get("NOD_AUTH_TOKEN")
            .filter(|v| !v.is_empty())
            .map(str::to_string);
        if let Some(raw) = &auth_token
            && !valid_token_shape(raw)
        {
            return Err(ConfigError::InvalidSensitiveValue {
                key: "NOD_AUTH_TOKEN",
                reason: "must be at least 43 characters of [A-Za-z0-9_-]",
            });
        }
        let public_url = get("NOD_PUBLIC_URL")
            .filter(|v| !v.trim().is_empty())
            .map(str::to_string);
        if let Some(raw) = &public_url {
            let ok = raw.starts_with("https://")
                || raw.starts_with("http://localhost")
                || raw.starts_with("http://127.0.0.1");
            if !ok {
                return Err(ConfigError::InvalidSensitiveValue {
                    key: "NOD_PUBLIC_URL",
                    reason: "must be an HTTPS URL or an HTTP localhost URL",
                });
            }
        }
        let burst_coalesce_ms = match get("NOD_BURST_COALESCE_MS") {
            None => 900,
            Some(raw) => raw
                .trim()
                .parse::<u64>()
                .map(|v| v.min(5000))
                .map_err(|_| {
                    invalid(
                        "NOD_BURST_COALESCE_MS",
                        raw,
                        "must be a whole number of milliseconds",
                    )
                })?,
        };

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
            owner_id,
            desktop,
            desktop_token,
            auth_token,
            public_url,
            burst_coalesce_ms,
            privacy_notice: None,
            disable_rate_limit: get("NOD_DISABLE_RATE_LIMIT") == Some("true"),
        })
    }
}

/// Upstream token shape: at least 43 characters from `[A-Za-z0-9_-]`.
pub fn valid_token_shape(value: &str) -> bool {
    value.len() >= 43
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Port of upstream `loadPrivacyNoticeFile`: an unset/blank path means
/// no notice; a configured path must be a readable UTF-8 file.
fn load_privacy_notice(path: Option<&String>) -> Result<Option<String>, ConfigError> {
    let Some(path) = path else { return Ok(None) };
    if path.trim().is_empty() {
        return Ok(None);
    }
    let content = std::fs::read_to_string(path).map_err(|_| {
        invalid(
            "NOD_PRIVACY_NOTICE_FILE",
            path,
            "Configure a valid public privacy notice.",
        )
    })?;
    let trimmed = content.trim();
    Ok(if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    })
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

    #[test]
    fn burst_coalesce_defaults_to_900_and_caps_at_5000() {
        assert_eq!(
            Config::from_pairs(&pairs(&[])).unwrap().burst_coalesce_ms,
            900
        );
        let capped = Config::from_pairs(&pairs(&[("NOD_BURST_COALESCE_MS", "99999")])).unwrap();
        assert_eq!(capped.burst_coalesce_ms, 5000);
        assert_eq!(capped.owner_id, "local-development");
    }

    #[test]
    fn desktop_mode_requires_uuid_owner_and_43_char_token() {
        let bad_owner = Config::from_pairs(&pairs(&[
            ("NOD_DESKTOP", "true"),
            ("NOD_DESKTOP_OWNER_ID", "not-a-uuid"),
            ("NOD_DESKTOP_AUTH_TOKEN", &"a".repeat(43)),
        ]))
        .unwrap_err();
        assert!(bad_owner.to_string().contains("NOD_DESKTOP_OWNER_ID"));

        let short_token = Config::from_pairs(&pairs(&[
            ("NOD_DESKTOP", "true"),
            (
                "NOD_DESKTOP_OWNER_ID",
                "550e8400-e29b-41d4-a716-446655440000",
            ),
            ("NOD_DESKTOP_AUTH_TOKEN", "short"),
        ]))
        .unwrap_err();
        assert!(short_token.to_string().contains("NOD_DESKTOP_AUTH_TOKEN"));
    }

    #[test]
    fn sensitive_configuration_errors_name_the_rule_without_retaining_the_value() {
        for (key, value, rule) in [
            ("NOD_AUTH_TOKEN", "private-token", "at least 43 characters"),
            (
                "NOD_DESKTOP_AUTH_TOKEN",
                "private-desktop-token",
                "at least 43 characters",
            ),
            (
                "NOD_PUBLIC_URL",
                "http://private-user:private-password@example.com",
                "must be an HTTPS URL or an HTTP localhost URL",
            ),
        ] {
            let mut input = pairs(&[
                ("NOD_DESKTOP", "true"),
                (
                    "NOD_DESKTOP_OWNER_ID",
                    "550e8400-e29b-41d4-a716-446655440000",
                ),
                ("NOD_DESKTOP_AUTH_TOKEN", &"a".repeat(43)),
            ]);
            input.insert(key.into(), value.into());
            let error = Config::from_pairs(&input).unwrap_err();
            let message = error.to_string();
            let debug = format!("{error:?}");
            assert!(message.contains(key) && message.contains(rule));
            for secret in [value, "private-user", "private-password"] {
                assert!(!message.contains(secret) && !debug.contains(secret));
            }
        }
    }
}
