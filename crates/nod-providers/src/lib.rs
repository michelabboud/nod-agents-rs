//! Vendor adapters behind the `nod-ports` traits.
//!
//! Phase 0 slice: the environment credential key store (port of
//! `src/providers/environment/key-store.ts`). Later phases add the
//! Postgres, Docker/Bollard, browser, Composio, chat, speech and
//! telemetry providers; see `docs/04-rust-crate-selection.md`.

pub mod composio;
pub mod composio_activity;
pub mod composio_files;
pub mod composio_provider;
pub mod discovered;
pub mod format;
pub mod key_stores;
pub mod llm;
pub mod model_error;
pub mod n8n;
pub mod posthog;
pub mod public_web;
pub mod settings;
pub mod telegram;
pub mod whatsapp;

pub use format::{telegram_text, whatsapp_text};
pub use key_stores::EnvironmentKeyStore;
pub use llm::{ChatClient, ProviderError};
pub use n8n::{N8nConfigError, N8nFeedback, N8nOnboardingEmail, N8nTraces, TraceRecord};
pub use posthog::{CapturedEvent, NoopProductAnalytics, PostHogAnalytics, ProductAnalytics};
pub use public_web::{
    PreviewImage, PublicLinkPreview, SiteIcon, SystemResolver, fetch_pinned, is_public_address,
    is_public_ipv4_address, public_url, raster_image_type,
};
pub use settings::ChatSdkSetupVerifier;
pub use telegram::{TelegramClient, TelegramError};
pub use whatsapp::{WhatsAppClient, WhatsAppError};
