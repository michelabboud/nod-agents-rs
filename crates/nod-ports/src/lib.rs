//! Capability ports: interfaces without vendor types.
//!
//! Port of the original `src/ports/` boundary. Vendor SDKs (Postgres,
//! Docker, Telegram, model providers) appear only in `nod-providers`;
//! product policy in `nod-server` / `nod-runtime` depends on these
//! traits and on `nod-shared` contract types only. Cargo's dependency
//! graph enforces what `scripts/check-architecture.mjs` enforces upstream.

pub mod agent;
pub mod channel_settings;
pub mod computer;
pub mod decisions;
pub mod discovered;
pub mod integration_identity;
pub mod integrations;
pub mod key_store;
pub mod proactivity;
pub mod speech;
pub mod trash;

pub use agent::{
    Agent, AgentAudio, AgentAudioInput, AgentError, AgentOutcome, AgentOutcomeStatus,
    HistoryMessage, ModelFailure, ModelFailureKind, SteerQueue, SteeredMessage, ToolCall, ToolDef,
    ToolExchange, ToolLoopEvent, ToolResult, TurnRequest, Usage, WaitingOutcome, WaitingReason,
};
pub use channel_settings::{
    ChannelLinkStatus, ChannelProvider, ChannelSetupConfiguration, ChannelSetupFailure,
    ChannelSetupSummary, ChannelSetupVerifier, LINK_STATES, SetupFailureReason,
    valid_telegram_secret, valid_telegram_user_id,
};
pub use computer::{
    ARTIFACT_CHUNK_BYTES, ARTIFACT_WRITE_CHUNK_BYTES, ArtifactPurpose, BROWSER_CHUNK_BYTES,
    BROWSER_FILE_BYTES, BROWSER_IMAGE_BYTES, BROWSER_REQUEST_BYTES, BROWSER_RESPONSE_BYTES,
    BrowserAction, BrowserActionKind, BrowserControl, BrowserDownloadInput, BrowserError,
    BrowserErrorCode, BrowserObservation, BrowserPage, BrowserPoint, BrowserResult,
    BrowserUploadInput, BrowserViewFrame, BrowserViewSink, CLI_INSTALL_TIMEOUT_MS,
    CONNECTED_CLI_DEFAULT_TIMEOUT_SECONDS, CardDestinations, CardDetails, CardEntry,
    CardExpiryField, CardFields, CliSource, Computer, ConnectedCli, ConnectedCliResult,
    CredentialInput, CredentialKind, CredentialSelector, CredentialSubmission, DownloadedFile,
    Expectations, HandoffInput, LOCAL_FILES_BATCH, LOCAL_FILES_READ_BYTES, LOCAL_FILES_WRITE_BYTES,
    LoadState, LocalFilesAction, MouseButton, MouseEvent, PageSubmits, ScreenState, ScreenStatus,
    ScrollDirection, SubmissionStatus, TypedLogin, WORKSPACE_DEFAULT_MAX_BYTES,
    WORKSPACE_DEFAULT_TIMEOUT_MS, WORKSPACE_MIN_TIMEOUT_MS, WORKSPACE_REQUEST_BYTES, Workspace,
    WorkspaceError, WorkspaceErrorCode, WorkspaceExecOptions, WorkspaceExecResult, WorkspaceResult,
    WorkspaceSession, is_local_files_action,
};
pub use decisions::{
    DecisionChoice, DecisionModel, DecisionQuestion, DecisionRequest, DecisionSelection, ForModel,
    ReviewModel,
};
pub use discovered::{
    DiscoveredCatalog, DiscoveredHttpResponse, DiscoveredOAuth, DiscoveredOAuthBegin,
    DiscoveredOAuthDiscovery, DiscoveredOAuthError, DiscoveredOAuthServerMetadata,
    DiscoveredOAuthState, DiscoveredOAuthTokens, DiscoveredResult, DiscoveredSignInRequired,
    DiscoveredTool, DiscoveredTransport, DiscoveredTransportError,
};
pub use integration_identity::IntegrationIdentityCheckpoint;
pub use integrations::*;
pub use key_store::{CredentialKeyStore, KeyStoreError, parse_credential_key};
pub use proactivity::{
    ObservationBatch, ObservationCursorExpired, ObservationQuery, ObservationRecord,
    ObservationSource,
};
pub use speech::{
    GeneratedAudio, SpeechAudioInput, SpeechProvider, SpeechProviderError, SpeechResult,
    SpeechSynthesisOptions, SpeechUsageCategory, SpeechUsageEvent, SpeechUsageOperation,
    SpeechUsagePricing, SpeechUsageReporter, SpeechUsageStatus,
};
pub use trash::Trash;
