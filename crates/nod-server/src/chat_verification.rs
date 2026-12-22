//! Chat verification-code acceptance (upstream `chat-verification.ts`).
//!
//! A security code typed into chat is never stored as message text:
//! the reserve transaction inserts the masked pending constant plus a
//! submission row carrying only an HMAC fingerprint, commits, and only
//! then hands the code (in memory only) to the payment submitter. The
//! finalize step rewrites the message to the masked (or cancelled)
//! constant. Every query is owner-scoped; other-owner ids produce the
//! same conflict as absent ids (no existence oracle).
//!
//! Recorded divergence from upstream (design
//! `2026-12-15-verification-accept-security-test-design.md` section 4):
//! upstream has no numeric attempt cap — the exactly-once entry claim
//! is its bound. This port adds `MAX_RESERVE_ATTEMPTS` distinct
//! reserves per request as fail-closed defense-in-depth for
//! non-consuming failures; at the cap a non-submitted finalize expires
//! the payment (`superseded`).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Row};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::payments::{Payments, VerificationReply, classify_verification_reply, security_code_in};
use crate::vault::CheckedKeyStore;

pub const TEXT_MASKED: &str = "Security code sent securely.";
pub const TEXT_PENDING: &str = "Security code received securely.";
pub const TEXT_CANCELLED: &str = "Security code cancelled before sending.";
pub const UNAVAILABLE_MESSAGE: &str =
    "This payment request is no longer available. Continue the task to request a new one.";
pub const SECURITY_CODE_ONLY: &str = "Send just the card\u{2019}s security code.";
pub const UNAVAILABLE_503: &str = "Verification is temporarily unavailable. Try again.";
pub const CLEARED_MESSAGE: &str = "This message was cancelled when the chat was cleared.";
const RESET_MESSAGE: &str = "This conversation has been reset. Reload it before continuing.";
const ALREADY_IN_USE_MESSAGE: &str =
    "This message ID is already in use. Send this as a new message.";
const REPLY_UNAVAILABLE_MESSAGE: &str = "The reply is unavailable in this conversation.";
const MORE_THAN_ONE_MESSAGE: &str = "More than one payment needs a security code. Reply to the payment request you want to complete.";
const CROSS_CHANNEL_MESSAGE: &str =
    "Open the secure payment link in Nod. Nod did not use this code.";
const CROSS_BOT_MESSAGE: &str = "Send this code in the chat that asked for it. Nod did not use it.";

/// Distinct reserves allowed per payment request before a
/// non-submitted finalize expires it (design section 4).
pub const MAX_RESERVE_ATTEMPTS: i64 = 3;

const FINGERPRINT_CONTEXT: &[u8] = b"nod:chat-verification:fingerprint:v1";

/// Upstream `waitingTurnSql(u, 'credentials')` (turn-chain.ts): the
/// turn waits on credentials in an unarchived thread and is not
/// superseded by a newer turn in the same session.
const WAITING_CREDENTIALS_U: &str = "u.status='waiting' AND u.waiting_reason='credentials' \
    AND EXISTS(SELECT 1 FROM threads wt WHERE wt.id=u.thread_id AND wt.owner_id=u.owner_id \
    AND wt.archived_at IS NULL) \
    AND NOT EXISTS(SELECT 1 FROM turns newer WHERE newer.owner_id=u.owner_id \
    AND newer.session_id=u.session_id AND newer.id<>u.id AND newer.started_at>=u.started_at)";

#[derive(Debug)]
pub enum AcceptError {
    Conflict(String),
    Unavailable,
    Cleared,
    Aborted,
    Db(sqlx::Error),
}

impl AcceptError {
    pub fn conflict(message: &str) -> Self {
        Self::Conflict(message.to_string())
    }
}

impl std::fmt::Display for AcceptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Constant strings only: a database error must never carry
        // submitted text, codes, or fingerprints into logs/responses.
        match self {
            Self::Conflict(message) => write!(f, "{message}"),
            Self::Unavailable => write!(f, "{UNAVAILABLE_503}"),
            Self::Cleared => write!(f, "{CLEARED_MESSAGE}"),
            Self::Aborted => write!(f, "{TEXT_CANCELLED}"),
            Self::Db(_) => write!(f, "verification store error"),
        }
    }
}

impl std::error::Error for AcceptError {}

impl From<sqlx::Error> for AcceptError {
    fn from(error: sqlx::Error) -> Self {
        Self::Db(error)
    }
}

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub type PersistOrdinaryHook =
    Arc<dyn for<'a> Fn(&'a mut PgConnection) -> BoxFut<'a, Result<(), AcceptError>> + Send + Sync>;
pub type PersistVerificationHook = Arc<
    dyn for<'a> Fn(&'a mut PgConnection, &'a AcceptResponse) -> BoxFut<'a, Result<(), AcceptError>>
        + Send
        + Sync,
>;
pub type PresentFailureHook =
    Arc<dyn Fn(Uuid) -> Pin<Box<dyn Future<Output = Option<String>> + Send>> + Send + Sync>;

#[derive(Debug, Clone, PartialEq)]
pub struct AcceptResponse {
    pub thread_id: Uuid,
    pub turn_id: Uuid,
    pub message_id: Uuid,
    pub message_text: String,
    /// `pending` | `submitted` | `unavailable` (cancelled folds to
    /// `unavailable` on the wire).
    pub verification_status: String,
}

#[derive(Debug, Clone)]
pub struct PaymentSubmitOutcome {
    pub status: &'static str,
    pub not_entered: bool,
}

pub trait PaymentSubmitter: Send + Sync + 'static {
    fn submit<'a>(
        &'a self,
        turn_id: Uuid,
        code: &'a str,
        payment_id: Uuid,
        cancelled: &'a (dyn Fn() -> bool + Send + Sync),
    ) -> BoxFut<'a, Result<PaymentSubmitOutcome, String>>;
}

/// Adapter over the production payments service.
pub struct PaymentsSubmitter(pub Arc<Payments>);

impl PaymentSubmitter for PaymentsSubmitter {
    fn submit<'a>(
        &'a self,
        turn_id: Uuid,
        code: &'a str,
        payment_id: Uuid,
        cancelled: &'a (dyn Fn() -> bool + Send + Sync),
    ) -> BoxFut<'a, Result<PaymentSubmitOutcome, String>> {
        Box::pin(async move {
            self.0
                .submit_code(turn_id, code, payment_id, cancelled)
                .await
                .map(|outcome| PaymentSubmitOutcome {
                    status: outcome.status,
                    not_entered: outcome.not_entered,
                })
        })
    }
}

/// One waiting payment request as exposed to the web client
/// (upstream `VerificationRequest`).
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingRequest {
    pub id: Uuid,
    pub turn_id: Uuid,
    pub kind: &'static str,
    pub bot_id: Option<Uuid>,
}

/// Input mirroring upstream `VerificationInput` plus the local-only
/// chat-cleared pin (`chat_cleared_at`: outer `None` = field absent,
/// `Some(None)` = explicit null pin).
#[derive(Clone)]
pub struct VerificationInput {
    pub client_message_id: Uuid,
    pub channel: Option<String>,
    pub thread_id: Option<Uuid>,
    pub reply_to_message_id: Option<Uuid>,
    pub verification_request_id: Option<Uuid>,
    pub bot_id: Option<Uuid>,
    pub receipt_only: bool,
    pub attachment_ids: Vec<Uuid>,
    pub chat_cleared_at: Option<Option<OffsetDateTime>>,
    pub cancelled: Arc<dyn Fn() -> bool + Send + Sync>,
    pub persist_ordinary: Option<PersistOrdinaryHook>,
    pub persist_verification: Option<PersistVerificationHook>,
}

impl VerificationInput {
    pub fn new(client_message_id: Uuid) -> Self {
        Self {
            client_message_id,
            channel: None,
            thread_id: None,
            reply_to_message_id: None,
            verification_request_id: None,
            bot_id: None,
            receipt_only: false,
            attachment_ids: Vec::new(),
            chat_cleared_at: None,
            cancelled: Arc::new(|| false),
            persist_ordinary: None,
            persist_verification: None,
        }
    }

    fn channel_name(&self) -> &str {
        self.channel.as_deref().unwrap_or("web")
    }
}

pub struct ChatVerification {
    pool: PgPool,
    owner_id: String,
    keys: Option<Arc<CheckedKeyStore>>,
    submit: Arc<dyn PaymentSubmitter>,
    present_failure: Option<PresentFailureHook>,
    refresh: Arc<dyn Fn() + Send + Sync>,
}

impl ChatVerification {
    pub fn new(
        pool: PgPool,
        owner_id: String,
        keys: Option<Arc<CheckedKeyStore>>,
        submit: Arc<dyn PaymentSubmitter>,
        present_failure: Option<PresentFailureHook>,
        refresh: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self {
            pool,
            owner_id,
            keys,
            submit,
            present_failure,
            refresh,
        }
    }

    /// Waiting payment requests on a channel (upstream `pending()`).
    /// Derived live from payment + waiting-turn state, never stored.
    pub async fn pending(&self, channel: &str) -> Result<Vec<PendingRequest>, AcceptError> {
        pending_requests(&self.pool, &self.owner_id, channel).await
    }

    /// Derive the fingerprint subkey from the verified master key.
    /// Called before the reserve transaction (key verification hits
    /// the pool); only a success is cached, and a failure surfaces as
    /// the constant 503 at the fingerprint points, never earlier.
    async fn fingerprint_subkey(&self) -> Option<[u8; 32]> {
        let keys = self.keys.as_ref()?;
        let master = keys.get_key().await.ok()?;
        Some(derive_subkey(&master))
    }

    fn fingerprint(
        subkey: Option<[u8; 32]>,
        owner_id: &str,
        input: &VerificationInput,
        code: &str,
    ) -> Result<String, AcceptError> {
        let Some(subkey) = subkey else {
            return Err(AcceptError::Unavailable);
        };
        Ok(fingerprint_hex(
            &subkey,
            owner_id,
            input.channel_name(),
            input.client_message_id,
            code,
        ))
    }

    fn aborted(cancelled: &(dyn Fn() -> bool + Send + Sync)) -> Result<(), AcceptError> {
        if cancelled() {
            Err(AcceptError::Aborted)
        } else {
            Ok(())
        }
    }
}

/// Waiting payment requests (upstream `pending()` SQL).
pub async fn pending_requests(
    pool: &PgPool,
    owner_id: &str,
    channel: &str,
) -> Result<Vec<PendingRequest>, AcceptError> {
    let sql = format!(
        "SELECT r.id AS id, u.id AS turn_id, u.bot_id AS bot_id \
         FROM vault_payments r JOIN turns u ON u.id=r.turn_id \
         WHERE r.owner_id=$1 AND u.owner_id=$1 AND u.channel=$2 \
           AND r.status='pending' AND {WAITING_CREDENTIALS_U} \
         ORDER BY u.created_at, r.id LIMIT 50"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(owner_id)
        .bind(channel)
        .fetch_all(pool)
        .await?;
    Ok(rows
        .iter()
        .map(|row| PendingRequest {
            id: row.get("id"),
            turn_id: row.get("turn_id"),
            kind: "payment",
            bot_id: row.get("bot_id"),
        })
        .collect())
}

/// Bind an assistant payment-question message to its request
/// (upstream `bindQuestion`): inserts only when exactly one pending
/// payment matches the turn/thread/channel waiting state.
pub async fn bind_question(
    conn: &mut PgConnection,
    owner_id: &str,
    turn_id: Uuid,
    message_id: Uuid,
) -> Result<(), AcceptError> {
    let sql = format!(
        "WITH pending AS (\n         SELECT r.id FROM vault_payments r \
         JOIN turns u ON u.id=r.turn_id AND u.owner_id=r.owner_id\n         \
         JOIN messages m ON m.turn_id=u.id AND m.thread_id=r.thread_id AND m.owner_id=r.owner_id\n         \
         WHERE m.id=$1 AND m.owner_id=$2 AND m.turn_id=$3 AND m.role='assistant'\n           \
         AND r.status='pending' AND u.channel='web'\n           AND {WAITING_CREDENTIALS_U}\n       ) \
         INSERT INTO chat_verification_questions(message_id,request_id)\n         \
         SELECT $1,id::text FROM pending WHERE (SELECT count(*) FROM pending)=1\n         \
         ON CONFLICT(message_id) DO NOTHING"
    );
    sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(message_id)
        .bind(owner_id)
        .bind(turn_id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

enum ReserveOutcome {
    None,
    Receipt(AcceptResponse),
    Reserved {
        thread_id: Uuid,
        turn_id: Uuid,
        request_id: Uuid,
        attempt_count: i64,
    },
}

impl ChatVerification {
    /// Upstream `accept()`: screen `text`, reserve under the thread
    /// lock, then submit outside any transaction. `Ok(None)` means
    /// ordinary fallthrough (the caller submits as a normal message);
    /// guard conflicts are 409s and the code is never routed ordinary.
    pub async fn accept(
        &self,
        text: &str,
        input: VerificationInput,
    ) -> Result<Option<AcceptResponse>, AcceptError> {
        Self::aborted(input.cancelled.as_ref())?;
        let bare_code = matches!(
            classify_verification_reply(text),
            VerificationReply::Code(_)
        );
        let code = security_code_in(text);
        let code_like = code.is_some() || code_bearing_payment_reply(text);
        if !bare_code && !code_like && input.verification_request_id.is_none() {
            return Ok(None);
        }
        if code.is_none() && input.verification_request_id.is_some() {
            return Err(AcceptError::conflict(SECURITY_CODE_ONLY));
        }
        let incompatible = !input.attachment_ids.is_empty();
        if incompatible && input.verification_request_id.is_some() {
            return Err(AcceptError::conflict(SECURITY_CODE_ONLY));
        }
        // Fetch/derive the key before taking the thread lock; a
        // failure only surfaces where a fingerprint is actually
        // needed (503), matching upstream lazy derivation.
        let subkey = if code.is_some() {
            self.fingerprint_subkey().await
        } else {
            None
        };
        let mut tx = self.pool.begin().await?;
        let outcome = self
            .reserve(
                &mut tx,
                &input,
                code.as_deref(),
                subkey,
                incompatible,
                code_like,
            )
            .await;
        let outcome = match outcome {
            Ok(outcome) => {
                tx.commit().await?;
                outcome
            }
            Err(error) => {
                tx.rollback().await.ok();
                return Err(error);
            }
        };
        let (thread_id, turn_id, request_id, attempt_count) = match outcome {
            ReserveOutcome::Reserved {
                thread_id,
                turn_id,
                request_id,
                attempt_count,
            } => (thread_id, turn_id, request_id, attempt_count),
            ReserveOutcome::None => return Ok(None),
            ReserveOutcome::Receipt(response) => return Ok(Some(response)),
        };
        let code_value = code.unwrap_or_default();
        (self.refresh)();
        let status: &'static str = if (input.cancelled)() {
            "cancelled"
        } else {
            match self
                .submit
                .submit(turn_id, &code_value, request_id, input.cancelled.as_ref())
                .await
            {
                Ok(result) if result.not_entered => "cancelled",
                Ok(result) if result.status == "submitted" => "submitted",
                _ => "unavailable",
            }
        };
        let response = AcceptResponse {
            thread_id,
            turn_id,
            message_id: input.client_message_id,
            message_text: if status == "cancelled" {
                TEXT_CANCELLED.to_string()
            } else {
                TEXT_MASKED.to_string()
            },
            verification_status: if status == "cancelled" {
                "unavailable".to_string()
            } else {
                status.to_string()
            },
        };
        // Finalize: one update writes submission status + message
        // text; the attempt-cap expiry rides in the same transaction.
        let mut finalize = self.pool.begin().await?;
        sqlx::query(
            "WITH changed AS (UPDATE chat_verification_submissions SET status=$2 \
             WHERE message_id=$1 RETURNING message_id) \
             UPDATE messages SET text=$3 WHERE id IN (SELECT message_id FROM changed)",
        )
        .bind(input.client_message_id)
        .bind(status)
        .bind(&response.message_text)
        .execute(finalize.as_mut())
        .await?;
        if status != "submitted" && attempt_count >= MAX_RESERVE_ATTEMPTS {
            sqlx::query(
                "UPDATE vault_payments SET status='superseded' \
                 WHERE id=$1 AND owner_id=$2 AND status='pending'",
            )
            .bind(request_id)
            .bind(&self.owner_id)
            .execute(finalize.as_mut())
            .await?;
        }
        finalize.commit().await?;
        if status == "cancelled" {
            (self.refresh)();
            Self::aborted(input.cancelled.as_ref())?;
        }
        if let Some(hook) = &input.persist_verification {
            let mut persist_tx = self.pool.begin().await?;
            hook(persist_tx.as_mut(), &response).await?;
            persist_tx.commit().await?;
        }
        if status == "unavailable" && input.persist_verification.is_none() {
            if let Some(hook) = &self.present_failure {
                if let Some(message) = hook(thread_id).await {
                    let message = message.trim();
                    if !message.is_empty() {
                        // The presenter receives only the thread id;
                        // its text is inserted verbatim (never the code).
                        sqlx::query(
                            "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id) \
                             SELECT $1,$2,'assistant',$3,u.thread_id,u.id FROM turns u \
                             JOIN threads th ON th.id=u.thread_id \
                             WHERE u.id=$4 AND u.owner_id=$2 AND th.owner_id=$2 AND th.id=$5 \
                             AND th.archived_at IS NULL",
                        )
                        .bind(Uuid::new_v4())
                        .bind(&self.owner_id)
                        .bind(message)
                        .bind(turn_id)
                        .bind(thread_id)
                        .execute(&self.pool)
                        .await?;
                    }
                }
            }
        }
        (self.refresh)();
        Ok(Some(response))
    }

    #[allow(clippy::too_many_arguments)]
    async fn reserve(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        input: &VerificationInput,
        code: Option<&str>,
        subkey: Option<[u8; 32]>,
        incompatible: bool,
        code_like_value: bool,
    ) -> Result<ReserveOutcome, AcceptError> {
        crate::thread::lock_thread(tx, &self.owner_id).await?;
        Self::aborted(input.cancelled.as_ref())?;
        let thread_id = crate::thread::active_thread_tx(tx, &self.owner_id).await?;
        // Local cleared-chat pin (upstream route-level intake
        // signal): a stale pin 409s before any lookup, exactly as
        // on the approval/main submit paths.
        if let Some(expected_cleared) = input.chat_cleared_at {
            let current: (bool,) = sqlx::query_as(
                "SELECT chat_cleared_at IS NOT DISTINCT FROM $2::timestamptz \
                 FROM threads WHERE id = $1 AND owner_id = $3",
            )
            .bind(thread_id)
            .bind(expected_cleared)
            .bind(&self.owner_id)
            .fetch_one(tx.as_mut())
            .await?;
            if !current.0 {
                return Err(AcceptError::Cleared);
            }
        }
        if input.thread_id.is_some_and(|pinned| pinned != thread_id) {
            return Err(AcceptError::conflict(RESET_MESSAGE));
        }
        let channel = input.channel_name();
        let previous = sqlx::query(
            "SELECT m.owner_id AS owner_id, m.thread_id AS thread_id, m.turn_id AS turn_id, \
             m.reply_to_message_id AS reply_to_message_id, m.text AS text, \
             u.owner_id AS turn_owner_id, u.channel AS channel, \
             v.request_id AS request_id, v.status AS status, \
             v.code_fingerprint AS code_fingerprint \
             FROM messages m LEFT JOIN turns u ON u.id=m.turn_id \
             LEFT JOIN chat_verification_submissions v ON v.message_id=m.id WHERE m.id=$1",
        )
        .bind(input.client_message_id)
        .fetch_optional(tx.as_mut())
        .await?;
        let previous_request: Option<String> = previous
            .as_ref()
            .and_then(|row| row.get::<Option<String>, _>("request_id"));
        if input.receipt_only && previous_request.is_none() {
            return Ok(ReserveOutcome::None);
        }
        if let Some(previous) = &previous {
            if previous_request.is_none() {
                if let Some(hook) = &input.persist_ordinary {
                    hook(tx.as_mut()).await?;
                }
                return Ok(ReserveOutcome::None);
            }
            let Some(code) = code else {
                return Err(AcceptError::conflict(SECURITY_CODE_ONLY));
            };
            let fingerprint = Self::fingerprint(subkey, &self.owner_id, input, code)?;
            let mismatch = previous.get::<String, _>("owner_id") != self.owner_id
                || previous
                    .get::<Option<String>, _>("turn_owner_id")
                    .as_deref()
                    != Some(self.owner_id.as_str())
                || previous.get::<Option<String>, _>("channel").as_deref() != Some(channel)
                || previous.get::<Option<Uuid>, _>("thread_id") != Some(thread_id)
                || previous.get::<Option<Uuid>, _>("reply_to_message_id")
                    != input.reply_to_message_id
                || (input.verification_request_id.is_some_and(|requested| {
                    previous_request.as_deref() != Some(requested.to_string().as_str())
                }))
                || incompatible
                || !constant_time_eq(
                    previous
                        .get::<Option<String>, _>("code_fingerprint")
                        .unwrap_or_default()
                        .as_bytes(),
                    fingerprint.as_bytes(),
                );
            if mismatch {
                return Err(AcceptError::conflict(ALREADY_IN_USE_MESSAGE));
            }
            let stored_status = previous.get::<Option<String>, _>("status");
            let response = AcceptResponse {
                thread_id: previous
                    .get::<Option<Uuid>, _>("thread_id")
                    .unwrap_or(thread_id),
                turn_id: previous
                    .get::<Option<Uuid>, _>("turn_id")
                    .unwrap_or(thread_id),
                message_id: input.client_message_id,
                message_text: previous.get::<String, _>("text"),
                verification_status: match stored_status.as_deref() {
                    Some("pending") => "pending".to_string(),
                    Some("submitted") => "submitted".to_string(),
                    _ => "unavailable".to_string(),
                },
            };
            if let Some(hook) = &input.persist_verification {
                hook(tx.as_mut(), &response).await?;
            }
            return Ok(ReserveOutcome::Receipt(response));
        }
        // Reply binding: a bound question fixes the request; codes
        // cannot attach to an arbitrary turn.
        let mut turn_id: Option<Uuid> = None;
        let mut request_id = input.verification_request_id;
        if let Some(reply_to) = input.reply_to_message_id {
            let target = sqlx::query(
                "SELECT u.id AS turn_id, q.request_id AS request_id FROM messages m \
                 JOIN turns u ON u.id=m.turn_id \
                 LEFT JOIN chat_verification_questions q ON q.message_id=m.id \
                 WHERE m.id=$1 AND m.owner_id=$2 AND u.owner_id=$2 AND u.channel=$3 \
                 AND m.thread_id=$4",
            )
            .bind(reply_to)
            .bind(&self.owner_id)
            .bind(channel)
            .bind(thread_id)
            .fetch_optional(tx.as_mut())
            .await?;
            let Some(target) = target else {
                return Err(AcceptError::conflict(REPLY_UNAVAILABLE_MESSAGE));
            };
            turn_id = Some(target.get("turn_id"));
            let bound: Option<String> = target.get("request_id");
            if let Some(bound) = bound {
                if request_id.is_some_and(|requested| requested.to_string() != bound) {
                    return Err(AcceptError::conflict(UNAVAILABLE_MESSAGE));
                }
                request_id = Some(Uuid::parse_str(&bound).map_err(|_| {
                    AcceptError::Db(sqlx::Error::Decode(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "bound request id",
                    ))))
                })?);
            } else {
                let has_payment: Option<(i32,)> = sqlx::query_as(
                    "SELECT 1 FROM vault_payments WHERE owner_id=$1 AND thread_id=$2 \
                     AND turn_id=$3 LIMIT 1",
                )
                .bind(&self.owner_id)
                .bind(thread_id)
                .bind(turn_id.expect("reply target turn"))
                .fetch_optional(tx.as_mut())
                .await?;
                if request_id.is_some() || has_payment.is_some() {
                    return Err(AcceptError::conflict(UNAVAILABLE_MESSAGE));
                }
            }
        }
        let requests_sql = format!(
            "SELECT r.id AS id, r.turn_id AS turn_id FROM vault_payments r \
             JOIN turns u ON u.id=r.turn_id \
             WHERE r.owner_id=$1 AND u.owner_id=$1 AND u.channel=$2 AND r.thread_id=$5 \
               AND r.status='pending' AND u.channel='web' \
               AND {WAITING_CREDENTIALS_U} \
               AND ($3::uuid IS NULL OR r.turn_id=$3) AND ($4::text IS NULL OR r.id::text=$4) \
               AND u.bot_id IS NOT DISTINCT FROM $6::uuid \
             ORDER BY u.created_at, r.id LIMIT 2"
        );
        let requests = sqlx::query(sqlx::AssertSqlSafe(requests_sql.as_str()))
            .bind(&self.owner_id)
            .bind(channel)
            .bind(turn_id)
            .bind(request_id.map(|id| id.to_string()))
            .bind(thread_id)
            .bind(input.bot_id)
            .fetch_all(tx.as_mut())
            .await?;
        if requests.is_empty() {
            if request_id.is_some() {
                return Err(AcceptError::conflict(UNAVAILABLE_MESSAGE));
            }
            let waiting_sql = format!(
                "SELECT u.channel AS channel, \
                 u.bot_id IS DISTINCT FROM $6::uuid AS elsewhere \
                 FROM vault_payments r JOIN turns u ON u.id=r.turn_id \
                 WHERE r.owner_id=$1 AND u.owner_id=$1 AND r.thread_id=$3 AND r.status='pending' \
                   AND (u.status IN ('queued','running','waiting') \
                     OR COALESCE(u.finished_at,u.created_at)>now()-interval '10 minutes') \
                   AND (r.turn_id=$5::uuid OR NOT EXISTS(SELECT 1 FROM turns newer \
                     WHERE newer.owner_id=u.owner_id AND newer.session_id=u.session_id \
                     AND newer.id<>u.id \
                     AND newer.created_at>u.created_at \
                     AND newer.created_at<now()-interval '10 minutes')) \
                   AND ($4::boolean OR u.channel=$2) \
                 ORDER BY elsewhere, u.created_at DESC, r.id LIMIT 1"
            );
            let waiting = sqlx::query(sqlx::AssertSqlSafe(waiting_sql.as_str()))
                .bind(&self.owner_id)
                .bind(channel)
                .bind(thread_id)
                .bind(code_like_value)
                .bind(turn_id)
                .bind(input.bot_id)
                .fetch_optional(tx.as_mut())
                .await?;
            if let Some(waiting) = waiting {
                let waiting_channel: String = waiting.get("channel");
                let elsewhere: bool = waiting.get("elsewhere");
                return Err(AcceptError::conflict(if waiting_channel != channel {
                    CROSS_CHANNEL_MESSAGE
                } else if elsewhere {
                    CROSS_BOT_MESSAGE
                } else {
                    SECURITY_CODE_ONLY
                }));
            }
            if let Some(hook) = &input.persist_ordinary {
                hook(tx.as_mut()).await?;
            }
            return Ok(ReserveOutcome::None);
        }
        if requests.len() != 1 {
            return Err(AcceptError::conflict(MORE_THAN_ONE_MESSAGE));
        }
        if incompatible || code.is_none() {
            return Err(AcceptError::conflict(SECURITY_CODE_ONLY));
        }
        let request: Uuid = requests[0].get("id");
        let request_turn: Uuid = requests[0].get("turn_id");
        let attempts: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM chat_verification_submissions WHERE request_id=$1",
        )
        .bind(request.to_string())
        .fetch_one(tx.as_mut())
        .await?;
        if attempts >= MAX_RESERVE_ATTEMPTS {
            return Err(AcceptError::conflict(UNAVAILABLE_MESSAGE));
        }
        let fingerprint = Self::fingerprint(subkey, &self.owner_id, input, code.unwrap())?;
        Self::aborted(input.cancelled.as_ref())?;
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id,reply_to_message_id) \
             VALUES($1,$2,'user',$3,$4,$5,$6)",
        )
        .bind(input.client_message_id)
        .bind(&self.owner_id)
        .bind(TEXT_PENDING)
        .bind(thread_id)
        .bind(request_turn)
        .bind(input.reply_to_message_id)
        .execute(tx.as_mut())
        .await?;
        sqlx::query(
            "INSERT INTO chat_verification_submissions(message_id,request_id,code_fingerprint) \
             VALUES($1,$2,$3)",
        )
        .bind(input.client_message_id)
        .bind(request.to_string())
        .bind(&fingerprint)
        .execute(tx.as_mut())
        .await?;
        Self::aborted(input.cancelled.as_ref())?;
        Ok(ReserveOutcome::Reserved {
            thread_id,
            turn_id: request_turn,
            request_id: request,
            attempt_count: attempts + 1,
        })
    }
}

// ---------------------------------------------------------------------------
// Fingerprint (hand-rolled HMAC-SHA256 over sha2; no new dependency,
// matching the helper already used in traces.rs byte-for-byte).
// ---------------------------------------------------------------------------

pub(crate) fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        let hashed = Sha256::digest(key);
        block[..32].copy_from_slice(&hashed);
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner: Vec<u8> = block.iter().map(|b| b ^ 0x36).collect();
    inner.extend_from_slice(message);
    let inner_hash = Sha256::digest(&inner);
    let mut outer: Vec<u8> = block.iter().map(|b| b ^ 0x5c).collect();
    outer.extend_from_slice(&inner_hash);
    Sha256::digest(&outer).to_vec()
}

pub(crate) fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub(crate) fn derive_subkey(master: &[u8; 32]) -> [u8; 32] {
    let digest = hmac_sha256(master, FINGERPRINT_CONTEXT);
    let mut subkey = [0u8; 32];
    subkey.copy_from_slice(&digest);
    subkey
}

pub(crate) fn fingerprint_hex(
    subkey: &[u8; 32],
    owner_id: &str,
    channel: &str,
    client_message_id: Uuid,
    code: &str,
) -> String {
    let payload = serde_json::to_vec(&[owner_id, channel, &client_message_id.to_string(), code])
        .unwrap_or_default();
    hex_encode(&hmac_sha256(subkey, &payload))
}

/// Length gate, then a constant-time XOR fold with no early exit on
/// matching content (upstream `timingSafeEqual` after length check).
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Upstream `codeBearingPaymentReply`: a standalone 3-4 digit number
/// plus a code/codigo/pin/otp/passcode/verification/cvv/cvc word,
/// each bounded by non-alphanumeric characters (regex-free scan).
pub fn code_bearing_payment_reply(text: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    standalone_digits(&chars) && has_code_word(&chars)
}

fn standalone_digits(chars: &[char]) -> bool {
    let mut i = 0;
    while i < chars.len() {
        if !chars[i].is_ascii_digit() {
            i += 1;
            continue;
        }
        let start = i;
        while i < chars.len() && chars[i].is_ascii_digit() {
            i += 1;
        }
        let before_ok = start == 0 || !chars[start - 1].is_alphanumeric();
        let after_ok = i >= chars.len() || !chars[i].is_alphanumeric();
        if (3..=4).contains(&(i - start)) && before_ok && after_ok {
            return true;
        }
    }
    false
}

fn has_code_word(chars: &[char]) -> bool {
    const WORDS: [&str; 8] = [
        "code",
        "c\u{f3}digo",
        "pin",
        "otp",
        "passcode",
        "verification",
        "cvv",
        "cvc",
    ];
    let lower: Vec<char> = chars
        .iter()
        .collect::<String>()
        .to_lowercase()
        .chars()
        .collect();
    for word in WORDS {
        let needle: Vec<char> = word.chars().collect();
        if needle.len() > lower.len() {
            continue;
        }
        for start in 0..=lower.len() - needle.len() {
            if lower[start..start + needle.len()] != needle[..] {
                continue;
            }
            let before_ok = start == 0 || !lower[start - 1].is_alphanumeric();
            let end = start + needle.len();
            let after_ok = end >= lower.len() || !lower[end].is_alphanumeric();
            if before_ok && after_ok {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    #[test]
    fn hmac_sha256_rfc4231_case1() {
        let digest = hmac_sha256(&[0x0bu8; 20], b"Hi There");
        assert_eq!(
            hex_encode(&digest),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
    }

    #[test]
    fn fingerprint_is_derived_and_sensitive() {
        let master = [7u8; 32];
        let subkey = derive_subkey(&master);
        assert_ne!(subkey, master);
        let client = Uuid::from_u128(42);
        let fp = fingerprint_hex(&subkey, "owner-a", "web", client, "7395");
        assert_eq!(fp.len(), 64);
        assert!(!fp.contains("7395"));
        assert_eq!(
            fp,
            fingerprint_hex(&subkey, "owner-a", "web", client, "7395")
        );
        assert_ne!(
            fp,
            fingerprint_hex(&subkey, "owner-a", "web", client, "1234")
        );
        assert_ne!(
            fp,
            fingerprint_hex(&subkey, "owner-b", "web", client, "7395")
        );
        assert_ne!(
            fp,
            fingerprint_hex(&subkey, "owner-a", "web", Uuid::from_u128(43), "7395")
        );
        // Manual two-step recomputation matches byte-for-byte.
        let payload = serde_json::to_vec(&["owner-a", "web", &client.to_string(), "7395"]).unwrap();
        assert_eq!(fp, hex_encode(&hmac_sha256(&subkey, &payload)));
    }

    #[test]
    fn constant_time_eq_cases() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
        assert!(!constant_time_eq(b"", b"x"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn code_bearing_cases() {
        assert!(code_bearing_payment_reply("my code is 1234"));
        assert!(code_bearing_payment_reply("O c\u{f3}digo \u{e9} 739"));
        assert!(code_bearing_payment_reply("CVV 7395"));
        assert!(code_bearing_payment_reply("pin 123"));
        assert!(!code_bearing_payment_reply("1234"));
        assert!(!code_bearing_payment_reply("invoice 1234 due today"));
        assert!(!code_bearing_payment_reply("code1234"));
        assert!(!code_bearing_payment_reply("my code is 12345"));
        assert!(!code_bearing_payment_reply("passcodeXYZ 123"));
    }

    struct FakeSubmitter {
        calls: Arc<StdMutex<Vec<String>>>,
        status: &'static str,
        not_entered: bool,
    }

    impl PaymentSubmitter for FakeSubmitter {
        fn submit<'a>(
            &'a self,
            _turn_id: Uuid,
            code: &'a str,
            _payment_id: Uuid,
            _cancelled: &'a (dyn Fn() -> bool + Send + Sync),
        ) -> BoxFut<'a, Result<PaymentSubmitOutcome, String>> {
            Box::pin(async move {
                self.calls.lock().unwrap().push(code.to_string());
                Ok(PaymentSubmitOutcome {
                    status: self.status,
                    not_entered: self.not_entered,
                })
            })
        }
    }

    fn fake_keys(pool: &PgPool, owner: &str) -> Arc<CheckedKeyStore> {
        Arc::new(CheckedKeyStore::new(
            Arc::new(crate::vault::EnvKeyStore {
                value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
            }),
            pool.clone(),
            owner.to_string(),
        ))
    }

    fn service(
        pool: &PgPool,
        owner: &str,
        keys: Option<Arc<CheckedKeyStore>>,
        fake: Arc<FakeSubmitter>,
    ) -> ChatVerification {
        ChatVerification::new(
            pool.clone(),
            owner.to_string(),
            keys,
            fake,
            None,
            Arc::new(|| {}),
        )
    }

    struct Seeded {
        thread_id: Uuid,
        turn_id: Uuid,
        payment_id: Uuid,
        question_id: Uuid,
    }

    async fn seed_waiting(pool: &PgPool, owner: &str) -> Seeded {
        let thread_id = Uuid::new_v4();
        let turn_id = Uuid::new_v4();
        let payment_id = Uuid::new_v4();
        let question_id = Uuid::new_v4();
        sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
            .bind(thread_id)
            .bind(owner)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,source,prompt,channel,status,waiting_reason,started_at) \
             VALUES($1,$2,$3,'user','pay','web','waiting','credentials',now())",
        )
        .bind(turn_id)
        .bind(owner)
        .bind(thread_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO vault_payments(id,owner_id,thread_id,turn_id,origin,amount_minor,currency,card_id,fields,document,destinations) \
             VALUES($1,$2,$3,$4,'https://shop.example',100,'USD','card-1','{}'::jsonb,'x','[]'::jsonb)",
        )
        .bind(payment_id)
        .bind(owner)
        .bind(thread_id)
        .bind(turn_id)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id) \
             VALUES($1,$2,'assistant','Enter your code',$3,$4)",
        )
        .bind(question_id)
        .bind(owner)
        .bind(thread_id)
        .bind(turn_id)
        .execute(pool)
        .await
        .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        bind_question(&mut conn, owner, turn_id, question_id)
            .await
            .unwrap();
        Seeded {
            thread_id,
            turn_id,
            payment_id,
            question_id,
        }
    }

    async fn cleanup(pool: &PgPool, owner: &str) {
        for sql in [
            "DELETE FROM messages WHERE owner_id=$1",
            "DELETE FROM vault_payments WHERE owner_id=$1",
            "DELETE FROM turns WHERE owner_id=$1",
            "DELETE FROM threads WHERE owner_id=$1",
            "DELETE FROM vault_key_check WHERE owner_id=$1",
        ] {
            sqlx::query(sql).bind(owner).execute(pool).await.ok();
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn chat_verification_accept_suite() {
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect(&url)
            .await
            .unwrap();

        // T1/T8: match masks, replay returns stored receipt, wrong
        // code under same client id conflicts.
        {
            let owner = format!("verif-t1-{}", Uuid::new_v4());
            crate::db::initialize_database(&pool, &owner).await.unwrap();
            let seeded = seed_waiting(&pool, &owner).await;
            let bound: Option<(String,)> = sqlx::query_as(
                "SELECT request_id FROM chat_verification_questions WHERE message_id=$1",
            )
            .bind(seeded.question_id)
            .fetch_optional(&pool)
            .await
            .unwrap();
            assert_eq!(bound.map(|row| row.0), Some(seeded.payment_id.to_string()));
            let fake = Arc::new(FakeSubmitter {
                calls: Arc::new(StdMutex::new(Vec::new())),
                status: "submitted",
                not_entered: false,
            });
            let svc = service(&pool, &owner, Some(fake_keys(&pool, &owner)), fake.clone());
            let pending = svc.pending("web").await.unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].id, seeded.payment_id);
            assert_eq!(pending[0].turn_id, seeded.turn_id);
            let client = Uuid::new_v4();
            let mut input = VerificationInput::new(client);
            input.reply_to_message_id = Some(seeded.question_id);
            let receipt = svc.accept("7395", input.clone()).await.unwrap().unwrap();
            assert_eq!(receipt.message_text, TEXT_MASKED);
            assert_eq!(receipt.verification_status, "submitted");
            assert_eq!(receipt.thread_id, seeded.thread_id);
            assert_eq!(fake.calls.lock().unwrap().as_slice(), ["7395"]);
            let stored: (String,) = sqlx::query_as("SELECT text FROM messages WHERE id=$1")
                .bind(client)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(stored.0, TEXT_MASKED);
            let fp: (String,) = sqlx::query_as(
                "SELECT code_fingerprint FROM chat_verification_submissions WHERE message_id=$1",
            )
            .bind(client)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(fp.0.len(), 64);
            assert!(!fp.0.contains("7395"));
            let replay = svc.accept("7395", input.clone()).await.unwrap().unwrap();
            assert_eq!(replay, receipt_view(&receipt));
            assert_eq!(fake.calls.lock().unwrap().len(), 1);
            let clash = svc.accept("1234", input).await;
            assert!(
                matches!(clash, Err(AcceptError::Conflict(ref m)) if m == ALREADY_IN_USE_MESSAGE)
            );
            assert_eq!(fake.calls.lock().unwrap().len(), 1);
            cleanup(&pool, &owner).await;
        }

        // T2/T3: attempt cap expires the payment after 3 reserves.
        {
            let owner = format!("verif-t2-{}", Uuid::new_v4());
            crate::db::initialize_database(&pool, &owner).await.unwrap();
            let seeded = seed_waiting(&pool, &owner).await;
            let fake = Arc::new(FakeSubmitter {
                calls: Arc::new(StdMutex::new(Vec::new())),
                status: "unavailable",
                not_entered: false,
            });
            let svc = service(&pool, &owner, Some(fake_keys(&pool, &owner)), fake.clone());
            for code in ["1111", "2222", "3333"] {
                let mut input = VerificationInput::new(Uuid::new_v4());
                input.reply_to_message_id = Some(seeded.question_id);
                let receipt = svc.accept(code, input).await.unwrap().unwrap();
                assert_eq!(receipt.verification_status, "unavailable");
                assert_eq!(receipt.message_text, TEXT_MASKED);
            }
            assert_eq!(fake.calls.lock().unwrap().len(), 3);
            let status: (String,) = sqlx::query_as("SELECT status FROM vault_payments WHERE id=$1")
                .bind(seeded.payment_id)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(status.0, "superseded");
            let mut input = VerificationInput::new(Uuid::new_v4());
            input.verification_request_id = Some(seeded.payment_id);
            let fourth = svc.accept("7395", input).await;
            assert!(
                matches!(fourth, Err(AcceptError::Conflict(ref m)) if m == UNAVAILABLE_MESSAGE)
            );
            assert_eq!(fake.calls.lock().unwrap().len(), 3);
            cleanup(&pool, &owner).await;
        }

        // T5: other-owner id is indistinguishable from absent.
        {
            let owner_a = format!("verif-t5a-{}", Uuid::new_v4());
            let owner_b = format!("verif-t5b-{}", Uuid::new_v4());
            crate::db::initialize_database(&pool, &owner_a)
                .await
                .unwrap();
            crate::db::initialize_database(&pool, &owner_b)
                .await
                .unwrap();
            let seeded = seed_waiting(&pool, &owner_a).await;
            let fake = Arc::new(FakeSubmitter {
                calls: Arc::new(StdMutex::new(Vec::new())),
                status: "submitted",
                not_entered: false,
            });
            let svc_b = service(
                &pool,
                &owner_b,
                Some(fake_keys(&pool, &owner_b)),
                fake.clone(),
            );
            let mut input = VerificationInput::new(Uuid::new_v4());
            input.verification_request_id = Some(seeded.payment_id);
            let result = svc_b.accept("7395", input).await;
            assert!(
                matches!(result, Err(AcceptError::Conflict(ref m)) if m == UNAVAILABLE_MESSAGE)
            );
            assert!(fake.calls.lock().unwrap().is_empty());
            cleanup(&pool, &owner_a).await;
            cleanup(&pool, &owner_b).await;
        }

        // T11: key unavailable fails closed 503, nothing persisted.
        {
            let owner = format!("verif-t11-{}", Uuid::new_v4());
            crate::db::initialize_database(&pool, &owner).await.unwrap();
            let seeded = seed_waiting(&pool, &owner).await;
            let fake = Arc::new(FakeSubmitter {
                calls: Arc::new(StdMutex::new(Vec::new())),
                status: "submitted",
                not_entered: false,
            });
            let svc = service(&pool, &owner, None, fake.clone());
            let client = Uuid::new_v4();
            let mut input = VerificationInput::new(client);
            input.reply_to_message_id = Some(seeded.question_id);
            let result = svc.accept("7395", input).await;
            assert!(matches!(result, Err(AcceptError::Unavailable)));
            assert!(fake.calls.lock().unwrap().is_empty());
            let rows: (i64,) = sqlx::query_as("SELECT count(*) FROM messages WHERE id=$1")
                .bind(client)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(rows.0, 0);
            cleanup(&pool, &owner).await;
        }

        // T12: wrapped code held 409 while pending; ordinary prose
        // and bare code with nothing waiting fall through.
        {
            let owner = format!("verif-t12-{}", Uuid::new_v4());
            crate::db::initialize_database(&pool, &owner).await.unwrap();
            let seeded = seed_waiting(&pool, &owner).await;
            let fake = Arc::new(FakeSubmitter {
                calls: Arc::new(StdMutex::new(Vec::new())),
                status: "submitted",
                not_entered: false,
            });
            let svc = service(&pool, &owner, Some(fake_keys(&pool, &owner)), fake.clone());
            let mut input = VerificationInput::new(Uuid::new_v4());
            input.reply_to_message_id = Some(seeded.question_id);
            let wrapped = svc.accept("my code is 7395", input).await;
            assert!(
                matches!(wrapped, Err(AcceptError::Conflict(ref m)) if m == SECURITY_CODE_ONLY)
            );
            assert!(fake.calls.lock().unwrap().is_empty());
            cleanup(&pool, &owner).await;

            let owner = format!("verif-t12b-{}", Uuid::new_v4());
            crate::db::initialize_database(&pool, &owner).await.unwrap();
            let svc = service(&pool, &owner, Some(fake_keys(&pool, &owner)), fake.clone());
            assert_eq!(
                svc.accept("hello there", VerificationInput::new(Uuid::new_v4()))
                    .await
                    .unwrap(),
                None
            );
            assert_eq!(
                svc.accept("7395", VerificationInput::new(Uuid::new_v4()))
                    .await
                    .unwrap(),
                None
            );
            cleanup(&pool, &owner).await;
        }
    }

    fn receipt_view(receipt: &AcceptResponse) -> AcceptResponse {
        receipt.clone()
    }
}
