//! Vendor adapters behind the `nod-ports` traits.
//!
//! Phase 0 slice: the environment credential key store (port of
//! `src/providers/environment/key-store.ts`). Later phases add the
//! Postgres, Docker/Bollard, browser, Composio, chat, speech and
//! telemetry providers; see `docs/04-rust-crate-selection.md`.

pub mod agent;
pub mod browser;
pub mod claude_relay;
pub mod composio;
pub mod composio_activity;
pub mod composio_files;
pub mod composio_provider;
pub mod decisions;
pub mod discovered;
pub mod format;
pub mod google_flights;
pub mod key_stores;
pub mod llm;
pub mod mail_check;
pub mod model_error;
pub mod model_oauth;
pub mod n8n;
pub mod otlp;
pub mod posthog;
pub mod public_web;
pub mod settings;
pub mod speech;
pub mod telegram;
pub mod trash;
pub mod whatsapp;
pub mod workspace;

pub use agent::{
    ChatClientAgent, ClaudeRelayAgent, agent_error_for, build_completion_request, kind_for_http,
    model_failure_for,
};
pub use claude_relay::{ClaudeRelayOptions, claude_relay_complete};
pub use format::{telegram_text, whatsapp_text};
pub use key_stores::EnvironmentKeyStore;
pub use llm::{ChatClient, ProviderError};
pub use mail_check::{
    Mail, MailCheck, MailCheckFn, MailVerdict, NoMailCheck, private_email_result,
};
/// Plan §3.2/§3.3 module names: the model OAuth module serves as both
/// `oauth` (OpenAI/OpenRouter) and `claude_cli` (Claude Code delegation).
pub use model_oauth as claude_cli;
pub use model_oauth as oauth;
pub use model_oauth::{
    AuthStatus, ChatGptCredential, ClaudeCliCredential, ClaudePickerModel, ModelOAuth, OAuthError,
    RefreshError, claude_login, claude_picker_models, claude_precheck, claude_refresh,
    filter_claude_picker_models, mint_claude_state, parse_auth_status_value,
    parse_chatgpt_credential, parse_claude_cli_credential, parse_version_triple, plan_credential,
    read_auth_status, resolve_claude_cli,
};
pub use n8n::{N8nConfigError, N8nFeedback, N8nOnboardingEmail, N8nTraces, TraceRecord};
pub use otlp::{UsageTelemetry, UsageTelemetryRecord};
pub use posthog::{CapturedEvent, NoopProductAnalytics, PostHogAnalytics, ProductAnalytics};
pub use public_web::{
    PreviewImage, PublicLinkPreview, SiteIcon, SystemResolver, fetch_pinned, is_public_address,
    is_public_ipv4_address, public_url, raster_image_type,
};
pub use settings::ChatSdkSetupVerifier;
pub use speech::{
    ElevenLabsSpeechProvider, OpenAiConnection, OpenAiSpeechProvider, OpenRouterSpeechProvider,
    OpenRouterTranscriptionProvider,
};
pub use telegram::{TelegramClient, TelegramError};
pub use trash::XdgTrash;
pub use whatsapp::{WhatsAppClient, WhatsAppError};
