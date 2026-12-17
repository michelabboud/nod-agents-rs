//! Verification-code acceptance (`verification.accept`, upstream
//! `chat-verification.ts`): a bare or labelled security code sent to
//! `POST /api/messages` is matched to the owner's pending payment on
//! a waiting-credentials turn, reserved under the thread lock with
//! only a constant pending text and an HMAC fingerprint persisted,
//! and only then handed to `Payments::submit_code` outside any
//! transaction. The code exists solely in memory between the reserve
//! commit and that call; it is never stored, logged, or echoed.
//!
//! Recorded divergence from upstream (design §4): a fail-closed cap
//! of [`MAX_RESERVE_ATTEMPTS`] distinct reserves per request. Each
//! reserve insert is one attempt; when a non-submitted outcome
//! reaches the cap the payment is expired (`superseded`) in the
//! finalize transaction, so later attempts answer 409 without
//! calling submit. Replays by `clientMessageId` never increment.

use std::future::Future;
use std::pin::Pin;

use axum::http::StatusCode;
use serde_json::Value;
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::ApiError;
use crate::db;
use crate::payments::{
    SubmitCodeOutcome, VerificationReply, classify_verification_reply, security_code_in,
};
use crate::thread;
use crate::vault::CheckedKeyStore;

/// Message text stored between the reserve commit and entry.
pub const PENDING_TEXT: &str = "Security code received securely.";
/// Message text after the code was entered.
pub const MASKED_TEXT: &str = "Security code sent securely.";
/// Message text when entry was known not to have happened.
pub const CANCELLED_TEXT: &str = "Security code entry was cancelled.";
/// 409 when a presented id (or a diverted code) carries no bare code,
/// or carries attachments.
pub const SECURITY_CODE_ONLY: &str = "Send just the card's security code.";
/// 409 when no live pending request matches (also the cross-owner
/// and unknown-id answer, so ids are not an existence oracle).
pub const UNAVAILABLE: &str = "This verification request is no longer available.";
/// 409 when a `clientMessageId` was reused with different inputs.
pub const ALREADY_IN_USE: &str = "This message ID is already in use. Send this as a new message.";
/// 409 when more than one pending request matches.
pub const MORE_THAN_ONE: &str = "Reply to the payment request you want to complete.";
/// 409 directing a code sent to the wrong bot chat.
pub const WRONG_CHAT: &str = "Send the code in the chat that asked for it.";
/// 409 directing a code sent on the wrong channel.
pub const WRONG_CHANNEL: &str = "Send the code in the app where the payment started.";
/// 409 when a `threadId` pin names a different conversation.
pub const CHAT_CHANGED: &str = "This conversation has changed. Send this as a new message.";
/// Constant 503 when the fingerprint key cannot be obtained.
pub const KEY_UNAVAILABLE: &str = "Verification is temporarily unavailable. Try again.";
/// Distinct reserves allowed per request before expiry (design §4).
pub const MAX_RESERVE_ATTEMPTS: i64 = 3;

const FINGERPRINT_DOMAIN: &[u8] = b"nod:chat-verification:fingerprint:v1";

/// Future returned by a submit-code hook.
pub type SubmitCodeFuture<'a> =
    Pin<Box<dyn Future<Output = Result<SubmitCodeOutcome, String>> + Send + 'a>>;
/// Submit hook called with `(payment_id, turn_id, code)` after the
/// reserve commit. Production wires `Payments::submit_code`; tests
/// may substitute a fake. The code argument must not be persisted.
pub type SubmitCodeFn<'a> = dyn Fn(Uuid, Uuid, String) -> SubmitCodeFuture<'a> + Send + Sync + 'a;

/// The masked receipt returned for an accepted (or replayed) code.
#[derive(Debug, Clone)]
pub struct VerificationReceipt {
    pub message_id: Uuid,
    pub turn_id: Uuid,
    pub thread_id: Uuid,
    pub message_text: String,
    pub verification_status: String,
}

/// Inputs for [`accept_verification`], mirroring the
/// `POST /api/messages` fields the upstream accept leg reads.
pub struct AcceptInput<'a> {
    pub owner_id: &'a str,
    pub channel: &'a str,
    pub text: &'a str,
    pub client_message_id: Option<Uuid>,
    pub thread_id: Option<Uuid>,
    pub reply_to_message_id: Option<Uuid>,
    pub verification_request_id: Option<Uuid>,
    pub bot_id: Option<Uuid>,
    pub has_attachments: bool,
    pub question_answer: Option<&'a Value>,
    pub chat_cleared_at: Option<Option<OffsetDateTime>>,
}

fn conflict(message: &str) -> ApiError {
    ApiError::new(StatusCode::CONFLICT, message)
}

fn key_unavailable() -> ApiError {
    ApiError::new(StatusCode::SERVICE_UNAVAILABLE, KEY_UNAVAILABLE)
}

/// Extract the code from a diverted reply: a bare code
/// (`classify_verification_reply`), a labelled code
/// (`security_code_in` plus the upstream label set), or the sole
/// trailing number of a wrapped reply. Ordinary prose, including
/// numbered prose that is not code-like, yields `None`.
pub fn extracted_verification_code(text: &str) -> Option<String> {
    match classify_verification_reply(text) {
        VerificationReply::Code(code) => Some(code),
        VerificationReply::Wrapped => security_code_in(text)
            .or_else(|| labelled_code_in(text))
            .or_else(|| trailing_code(text)),
        VerificationReply::Invalid | VerificationReply::Ordinary => {
            security_code_in(text).or_else(|| labelled_code_in(text))
        }
    }
}

/// Whether the text carries an extractable verification code and
/// should be screened by the accept leg before ordinary intake.
pub fn looks_like_verification_code(text: &str) -> bool {
    extracted_verification_code(text).is_some()
}

/// A 3-4 digit number labelled code/pin/otp/passcode/verification
/// (upstream `codeBearingPaymentReply`); `security_code_in` covers
/// the security-code/cvv/cvc labels.
fn labelled_code_in(text: &str) -> Option<String> {
    let lower = text.to_lowercase();
    let chars: Vec<char> = lower.chars().collect();
    let mut found: Vec<String> = Vec::new();
    for keyword in [
        "security code",
        "passcode",
        "verification",
        "code",
        "pin",
        "otp",
        "cvv",
        "cvc",
    ] {
        let kw: Vec<char> = keyword.chars().collect();
        let mut from = 0;
        while from + kw.len() <= chars.len() {
            let Some(rel) = chars[from..]
                .windows(kw.len())
                .position(|window| window == kw.as_slice())
            else {
                break;
            };
            let start = from + rel;
            let boundary = |c: char| !(c.is_ascii_alphanumeric() || c == '_');
            let before_ok = start == 0 || boundary(chars[start - 1]);
            let after_ok = chars.get(start + kw.len()).is_none_or(|c| boundary(*c));
            let mut pos = start + kw.len();
            // Optional "is" after whitespace.
            let mut probe = pos;
            while probe < chars.len() && chars[probe].is_whitespace() {
                probe += 1;
            }
            if probe > pos
                && chars.get(probe) == Some(&'i')
                && chars.get(probe + 1) == Some(&'s')
                && !chars
                    .get(probe + 2)
                    .is_some_and(|c| c.is_ascii_alphanumeric())
            {
                pos = probe + 2;
            }
            let mut p = pos;
            while p < chars.len()
                && (chars[p].is_whitespace() || chars[p] == ':' || chars[p] == '=')
            {
                p += 1;
            }
            if before_ok && after_ok && p > pos {
                let digit_start = p;
                while p < chars.len() && chars[p].is_ascii_digit() {
                    p += 1;
                }
                let digits: String = chars[digit_start..p].iter().collect();
                let followed_by_digit = p < chars.len() && chars[p].is_ascii_digit();
                if (3..=4).contains(&digits.len()) && !followed_by_digit && !found.contains(&digits)
                {
                    found.push(digits);
                }
            }
            from = start + 1;
        }
    }
    if found.len() == 1 {
        found.into_iter().next()
    } else {
        None
    }
}

/// The sole trailing number of a wrapped reply (`my code is 1234`,
/// `O código é 739`): digits and inner spaces at the very end.
fn trailing_code(text: &str) -> Option<String> {
    let trimmed = text.trim().trim_end_matches(['.', '!']).trim_end();
    let chars: Vec<char> = trimmed.chars().collect();
    let mut start = chars.len();
    while start > 0
        && (chars[start - 1].is_ascii_digit()
            || chars[start - 1] == ' '
            || chars[start - 1] == '\t')
    {
        start -= 1;
    }
    let digits: String = chars[start..]
        .iter()
        .filter(|c| c.is_ascii_digit())
        .collect();
    let has_prefix_word = chars[..start].iter().any(|c| c.is_alphanumeric());
    if (3..=8).contains(&digits.len()) && has_prefix_word {
        Some(digits)
    } else {
        None
    }
}

/// Hex HMAC fingerprint of a code (design §5, byte-identical to
/// upstream): `subkey = HMAC(master, domain)`, then
/// `hex(HMAC(subkey, JSON[owner, channel, clientMessageId, code]))`.
/// The code itself is never persisted; only this fingerprint is.
pub fn code_fingerprint(
    master: &[u8; 32],
    owner_id: &str,
    channel: &str,
    client_message_id: &str,
    code: &str,
) -> Result<String, String> {
    let subkey = crate::vault::hmac_sha256(master, FINGERPRINT_DOMAIN);
    let payload = serde_json::to_vec(&[owner_id, channel, client_message_id, code])
        .map_err(|_| "fingerprint encoding failed".to_string())?;
    let digest = crate::vault::hmac_sha256(&subkey, &payload);
    Ok(digest.iter().map(|b| format!("{b:02x}")).collect())
}

/// Constant-time fingerprint comparison: hex-decode both sides to
/// 32 bytes (length is not secret), then XOR-fold every byte with
/// no early exit. Never compare fingerprint strings directly.
pub fn fingerprints_equal(left: &str, right: &str) -> bool {
    let (Some(left), Some(right)) = (hex_32(left), hex_32(right)) else {
        return false;
    };
    let mut acc: u8 = 0;
    for i in 0..32 {
        acc |= left[i] ^ right[i];
    }
    acc == 0
}

fn hex_32(value: &str) -> Option<[u8; 32]> {
    let bytes = value.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = (hex_value(bytes[2 * i])? << 4) | hex_value(bytes[2 * i + 1])?;
    }
    Some(out)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Screen one `POST /api/messages` submit through the verification
/// accept leg. `Ok(None)` means the text is not diverted (or a
/// choice-only question answer bypasses on an unbound target) and
/// the caller continues with ordinary intake. `Ok(Some(receipt))`
/// is a masked accept or an exact replay. Errors are constant 409
/// bodies or the constant 503 key failure; no error or log line
/// here carries the submitted text, the code, or downstream error
/// details.
pub async fn accept_verification(
    pool: &PgPool,
    keys: &CheckedKeyStore,
    submit: &SubmitCodeFn<'_>,
    input: &AcceptInput<'_>,
) -> Result<Option<VerificationReceipt>, ApiError> {
    let presented = input.verification_request_id;
    let code = extracted_verification_code(input.text);
    if presented.is_none() && code.is_none() {
        return Ok(None);
    }
    if presented.is_some() && (code.is_none() || input.has_attachments) {
        return Err(conflict(SECURITY_CODE_ONLY));
    }
    if code.is_some() && input.has_attachments {
        return Err(conflict(SECURITY_CODE_ONLY));
    }
    let Some(code) = code else {
        return Ok(None);
    };
    // Fingerprint first: a key failure is a constant 503 raised
    // before any insert and before ordinary fall-through.
    let client_message_id = input
        .client_message_id
        .map(|id| id.to_string())
        .unwrap_or_default();
    let master = keys.get_key().await.map_err(|_| key_unavailable())?;
    let fingerprint = code_fingerprint(
        &master,
        input.owner_id,
        input.channel,
        &client_message_id,
        &code,
    )
    .map_err(|_| key_unavailable())?;

    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("verification_tx", e))?;
    thread::lock_thread(&mut tx, input.owner_id)
        .await
        .map_err(|e| ApiError::internal("verification_lock", e))?;
    let locked_thread = thread::active_thread_tx(&mut tx, input.owner_id)
        .await
        .map_err(|e| ApiError::internal("verification_thread", e))?;
    if let Some(expected_cleared) = input.chat_cleared_at {
        let current: (bool,) = sqlx::query_as(
            "SELECT chat_cleared_at IS NOT DISTINCT FROM $2::timestamptz \
             FROM threads WHERE id = $1 AND owner_id = $3",
        )
        .bind(locked_thread)
        .bind(expected_cleared)
        .bind(input.owner_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| ApiError::internal("verification_cleared", e))?;
        if !current.0 {
            return Err(conflict(
                "This message was cancelled when the chat was cleared.",
            ));
        }
    }
    if input.thread_id.is_some_and(|pin| pin != locked_thread) {
        return Err(conflict(CHAT_CHANGED));
    }

    // Question-answer screen (design §8): a choice-only answer on
    // an unbound target stays ordinary; any other code-carrying
    // answer against the bound payment question is held back.
    if input.question_answer.is_some() {
        let bound = match input.reply_to_message_id {
            Some(reply_id) => {
                db::chat_verification_question_request(&mut *tx, input.owner_id, reply_id)
                    .await
                    .map_err(|e| ApiError::internal("verification_bound", e))?
            }
            None => None,
        };
        let choice_only = input.question_answer.is_some_and(|value| {
            matches!(
                thread::parse_question_answer(value),
                Ok(thread::QuestionAnswer::ChoiceIds { custom: false, .. })
            )
        });
        if choice_only && bound.is_none() {
            return Ok(None);
        }
        if bound.is_some() && !choice_only {
            return Err(conflict(SECURITY_CODE_ONLY));
        }
    }

    // Replay by clientMessageId: an exact re-send returns the
    // stored receipt without re-entering; any mismatch is the
    // already-in-use 409 and never falls through to ordinary.
    if let Some(client_id) = input.client_message_id {
        let previous = db::find_chat_verification_replay(&mut *tx, input.owner_id, client_id)
            .await
            .map_err(|e| ApiError::internal("verification_replay", e))?;
        if let Some(previous) = previous {
            let stored_fingerprint = previous.code_fingerprint.as_deref().unwrap_or_default();
            let mismatch = previous.submission_status.is_none()
                || previous.turn_owner_id.as_deref() != Some(input.owner_id)
                || previous.turn_channel.as_deref() != Some(input.channel)
                || previous.thread_id != Some(locked_thread)
                || previous.reply_to_message_id != input.reply_to_message_id
                || (presented.is_some()
                    && previous.request_id.as_deref()
                        != presented.map(|id| id.to_string()).as_deref())
                || previous.has_attachments != input.has_attachments
                || !fingerprints_equal(stored_fingerprint, &fingerprint);
            if mismatch {
                return Err(conflict(ALREADY_IN_USE));
            }
            let Some(turn_id) = previous.turn_id.or(previous.payment_turn_id) else {
                return Err(conflict(UNAVAILABLE));
            };
            let verification_status = if previous.message_text == PENDING_TEXT {
                "pending"
            } else if previous.submission_status.as_deref() == Some("submitted") {
                "submitted"
            } else {
                "unavailable"
            };
            return Ok(Some(VerificationReceipt {
                message_id: previous.message_id,
                turn_id,
                thread_id: locked_thread,
                message_text: previous.message_text,
                verification_status: verification_status.to_string(),
            }));
        }
    }

    // Reply binding: the target must belong to this owner, channel,
    // and locked thread. A bound target fixes the request; codes
    // cannot attach to an arbitrary turn.
    let mut effective_presented = presented;
    let mut reply_turn: Option<Uuid> = None;
    if let Some(reply_id) = input.reply_to_message_id {
        let target = db::chat_verification_reply_target(&mut *tx, input.owner_id, reply_id)
            .await
            .map_err(|e| ApiError::internal("verification_reply_target", e))?;
        let Some((target_thread, target_turn, target_channel)) = target else {
            return Err(conflict(UNAVAILABLE));
        };
        if target_thread != Some(locked_thread) || target_channel.as_deref() != Some(input.channel)
        {
            return Err(conflict(UNAVAILABLE));
        }
        let bound = db::chat_verification_question_request(&mut *tx, input.owner_id, reply_id)
            .await
            .map_err(|e| ApiError::internal("verification_bound", e))?;
        if let Some(bound_text) = bound {
            let bound_id = Uuid::parse_str(&bound_text).map_err(|_| conflict(UNAVAILABLE))?;
            if presented.is_some_and(|id| id != bound_id) {
                return Err(conflict(UNAVAILABLE));
            }
            effective_presented = Some(bound_id);
        } else {
            if presented.is_some() {
                return Err(conflict(UNAVAILABLE));
            }
            if let Some(turn_id) = target_turn {
                let has_payment =
                    db::chat_verification_payment_for_turn(&mut *tx, input.owner_id, turn_id)
                        .await
                        .map_err(|e| ApiError::internal("verification_turn_payment", e))?;
                if has_payment {
                    return Err(conflict(UNAVAILABLE));
                }
            }
            reply_turn = target_turn;
        }
    }

    // Pending match: exactly the owner's pending payments on
    // waiting-credentials turns in the locked thread.
    let matches = db::pending_chat_verification_matches(
        &mut *tx,
        input.owner_id,
        locked_thread,
        input.bot_id,
        effective_presented,
        reply_turn,
    )
    .await
    .map_err(|e| ApiError::internal("verification_match", e))?;
    if matches.len() > 1 {
        return Err(conflict(MORE_THAN_ONE));
    }
    let Some(matched) = matches.into_iter().next() else {
        if effective_presented.is_some() {
            return Err(conflict(UNAVAILABLE));
        }
        // No presented id: a recent pending payment elsewhere holds
        // the code back with a directing 409; nothing waiting at
        // all falls through to ordinary submit.
        let recent = db::recent_pending_chat_verifications(&mut *tx, input.owner_id)
            .await
            .map_err(|e| ApiError::internal("verification_recent", e))?;
        if recent.is_empty() {
            return Ok(None);
        }
        if recent.iter().any(|row| row.channel != input.channel) {
            return Err(conflict(WRONG_CHANNEL));
        }
        if recent.iter().any(|row| row.bot_id != input.bot_id) {
            return Err(conflict(WRONG_CHAT));
        }
        if recent.iter().any(|row| row.thread_id != locked_thread) {
            return Err(conflict(WRONG_CHAT));
        }
        return Err(conflict(SECURITY_CODE_ONLY));
    };

    // Reserve-then-act: count attempts under the thread lock, then
    // insert the pending-constant message and the fingerprint-only
    // submission and commit before any entry attempt.
    let request_text = matched.payment_id.to_string();
    let prior_attempts =
        db::chat_verification_attempt_count(&mut *tx, input.owner_id, &request_text)
            .await
            .map_err(|e| ApiError::internal("verification_attempts", e))?;
    if prior_attempts >= MAX_RESERVE_ATTEMPTS {
        return Err(conflict(UNAVAILABLE));
    }
    let message_id = input.client_message_id.unwrap_or_else(Uuid::new_v4);
    db::insert_chat_verification_reserve(
        &mut *tx,
        input.owner_id,
        message_id,
        locked_thread,
        matched.turn_id,
        input.reply_to_message_id,
        input.bot_id,
        &request_text,
        &fingerprint,
        PENDING_TEXT,
    )
    .await
    .map_err(|e| ApiError::internal("verification_reserve", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("verification_commit", e))?;

    // Act outside any transaction. The extracted code lives only in
    // this stack frame; a downstream error string is discarded
    // unlogged because it may carry browser detail echoing input.
    let outcome = submit(matched.payment_id, matched.turn_id, code).await;
    let (status, final_text): (&str, &str) = match &outcome {
        Ok(outcome) if outcome.status == "submitted" => ("submitted", MASKED_TEXT),
        Ok(outcome) if outcome.not_entered => ("unavailable", CANCELLED_TEXT),
        Ok(_) => ("unavailable", MASKED_TEXT),
        Err(_) => ("unavailable", MASKED_TEXT),
    };
    let expire_payment = if status != "submitted" && prior_attempts + 1 >= MAX_RESERVE_ATTEMPTS {
        Some(matched.payment_id)
    } else {
        None
    };

    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("verification_finalize_tx", e))?;
    thread::lock_thread(&mut tx, input.owner_id)
        .await
        .map_err(|e| ApiError::internal("verification_finalize_lock", e))?;
    db::finalize_chat_verification(
        &mut *tx,
        input.owner_id,
        message_id,
        status,
        final_text,
        expire_payment,
    )
    .await
    .map_err(|e| ApiError::internal("verification_finalize", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("verification_finalize_commit", e))?;

    Ok(Some(VerificationReceipt {
        message_id,
        turn_id: matched.turn_id,
        thread_id: locked_thread,
        message_text: final_text.to_string(),
        verification_status: status.to_string(),
    }))
}
