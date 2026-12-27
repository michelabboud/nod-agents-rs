//! Channel drain, webhook entry, and transport supervision
//! (Phase 4 Slice 7 Part B; upstream `src/server/channels.ts`):
//! Telegram/WhatsApp webhook handlers, the single-flight inbox
//! accept path (pairing, commands, verification screening, approval pre-read, native-reply
//! resolution, `submit` intake in the caller's transaction),
//! approval/interaction tap routing through the approvals answer
//! paths, reaction replies, the hot-swap supervisor that spawns
//! the Telegram long-poll loop when configured, and a compact
//! outbox tick (discovery of channel-turn assistant replies, then
//! claim → present → post → sent).
//!
//! Wire concerns (secret/signature gates, normalization, provider
//! sends, poll cursor) live in `channel_transports` (Part A) over
//! the `nod-providers` clients; this module owns persistence and
//! routing. Fail-closed throughout: unconfigured providers have
//! no handler (404), bad secrets refuse (401), strangers drop
//! without a turn, and media that cannot be stored (the normalized
//! metadata carries no provider file id, so bytes cannot be
//! downloaded here) is tombstoned `discarded` rather than
//! submitted as a fabricated transcript. Voice-note transcription
//! needs the provider file id threaded through normalization —
//! recorded as a Part A seam gap, not papered over.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use nod_ports::ChannelProvider;
use nod_providers::telegram::TapResult;
use nod_providers::whatsapp::whatsapp_linked::is_nod_message_id;

use crate::channel_settings::ChannelSettings;
use crate::channel_transports::{
    ApprovalAck, ApprovalDelivery, InboundMessage, InboundReaction, MessagingTransport,
    NormalizedUpdate, OutboundMessage, PollSink, TelegramConfig, TelegramMode, TelegramTransport,
    TransportError, WhatsAppCloudTransport, WhatsAppConfig, contains_private_link,
    conversation_channel, inbound_message_id, normalize_telegram_update,
    normalize_whatsapp_envelope, reaction_reply_source_id, run_telegram_poll_loop,
    telegram_webhook_authorized, verify_whatsapp_challenge,
};
use crate::chat_verification::{self, AcceptInput, VerificationReceipt};
use crate::db::WAITING_CREDENTIALS_SQL;
use crate::events::EventBus;
use crate::payments::{Payments, VerificationReply, classify_verification_reply, security_code_in};
use crate::vault::CheckedKeyStore;
use crate::{AppState, thread};

const VERIFICATION_REFUSED_TEXT: &str = "This security code could not be accepted. Reply to the payment request in the app where it started.";

fn provider_error(message: impl std::fmt::Display) -> TransportError {
    TransportError::Provider(message.to_string())
}

/// Live re-evaluation of the upstream `permitted()` gate against
/// the current settings environment (hot-swap safe): provider
/// configured and sender linked. Telegram normalization already
/// gates its sender; WhatsApp Cloud relies on this gate.
fn permitted(env: &BTreeMap<String, String>, provider: ChannelProvider, sender_id: &str) -> bool {
    match provider {
        ChannelProvider::Telegram => TelegramConfig::from_environment(env)
            .ok()
            .flatten()
            .is_some_and(|config| config.allowed_user_id.as_deref() == Some(sender_id)),
        ChannelProvider::Whatsapp => WhatsAppConfig::from_environment(env)
            .ok()
            .flatten()
            .is_some_and(|config| {
                config.allowed_number == sender_id
                    || env
                        .get("WHATSAPP_ALLOWED_LID")
                        .is_some_and(|lid| lid == sender_id)
            }),
    }
}

/// The drain: owns inbox/outbox persistence and turn routing for
/// both ingress paths (webhook handlers and the poll loop sink).
/// One `Arc` is shared by the supervisor-spawned poll loop and
/// built per-request by the webhook handlers from `AppState`.
pub struct ChannelDrain {
    data_root: std::path::PathBuf,
    pool: PgPool,
    owner_id: String,
    settings: Arc<ChannelSettings>,
    approvals: Option<Arc<crate::approvals::Approvals>>,
    payments: Option<Arc<Payments>>,
    vault_keys: Option<Arc<CheckedKeyStore>>,
    shutdown: CancellationToken,
    events: EventBus,
    wake: Arc<Notify>,
    burst_coalesce_ms: u64,
}

impl ChannelDrain {
    pub fn from_state(state: &AppState) -> Option<Arc<Self>> {
        Some(Arc::new(Self {
            data_root: state.data_root.clone(),
            pool: state.pool.clone()?,
            owner_id: state.owner_id.clone(),
            settings: state.channel_settings.clone()?,
            approvals: state.approvals.clone(),
            payments: state.payments.clone(),
            vault_keys: state.vault_keys.clone(),
            shutdown: state.shutdown_token.clone(),
            events: state.events.clone(),
            wake: state.wake.clone(),
            burst_coalesce_ms: state.burst_coalesce_ms,
        }))
    }

    async fn environment(&self) -> Result<BTreeMap<String, String>, TransportError> {
        self.settings
            .environment()
            .await
            .map_err(|error| provider_error(format!("{error:?}")))
    }

    /// Accept one normalized batch (poll sink and webhook share
    /// this; upstream replays poll updates through `receive`).
    /// A `Dropped` update is an ACK outcome, never an error.
    pub async fn accept_updates(
        &self,
        events: Vec<NormalizedUpdate>,
    ) -> Result<(), TransportError> {
        let env = self.environment().await?;
        for event in events {
            match event {
                NormalizedUpdate::Dropped { reason } => {
                    tracing::debug!(
                        event = "channel_inbound_dropped",
                        reason,
                        "channel update dropped"
                    );
                }
                NormalizedUpdate::Pairing(request) => match self.settings.pair(&request).await {
                    Ok(redeemed) => {
                        tracing::info!(
                            event = "channel_pairing_completed",
                            redeemed,
                            "channel pairing processed"
                        );
                    }
                    Err(error) => {
                        return Err(provider_error(format!("{error:?}")));
                    }
                },
                NormalizedUpdate::Message(message) => {
                    self.accept_message(&env, &message).await?;
                }
                NormalizedUpdate::Reaction(reaction) => {
                    self.accept_reaction(&env, &reaction).await?;
                }
                NormalizedUpdate::Approval(tap) => {
                    self.accept_approval(&env, &tap).await;
                }
                NormalizedUpdate::Interaction(tap) => {
                    self.accept_interaction(&env, &tap).await;
                }
            }
        }
        Ok(())
    }

    /// Tombstone an inbox row (`discarded`): dedupes redelivery
    /// and records attribution without creating a turn.
    async fn insert_discarded(
        &self,
        msg: &InboundMessage,
        source_id: &str,
        channel: &str,
        message_uuid: Uuid,
    ) -> Result<(), TransportError> {
        let received_at = received_at(msg.sent_at_secs);
        sqlx::query(
            "INSERT INTO channel_inbox(source_id, provider, account_id, sender_id, thread_id, \
             text, received_at, state, message_id, owner_id, channel, provider_reply_id, attachments) \
             VALUES($1,$2,$3,$4,$5,$6,$7,'discarded',$8,$9,$10,$11,$12) \
             ON CONFLICT (source_id) DO NOTHING",
        )
        .bind(source_id)
        .bind(msg.provider.as_str())
        .bind(&msg.account_id)
        .bind(&msg.sender_id)
        .bind(&msg.thread_id)
        .bind(&msg.text)
        .bind(received_at)
        .bind(message_uuid)
        .bind(&self.owner_id)
        .bind(channel)
        .bind(msg.reply_to_provider_id.as_deref())
        .bind(attachments_json(msg))
        .execute(&self.pool)
        .await
        .map_err(provider_error)?;
        Ok(())
    }
}

fn received_at(sent_at_secs: i64) -> time::OffsetDateTime {
    time::OffsetDateTime::from_unix_timestamp(sent_at_secs)
        .unwrap_or_else(|_| time::OffsetDateTime::now_utc())
}

impl ChannelDrain {
    async fn accept_message(
        &self,
        env: &BTreeMap<String, String>,
        msg: &InboundMessage,
    ) -> Result<(), TransportError> {
        let source_id = msg.source_id();
        let channel = conversation_channel(msg.provider, &msg.account_id, &msg.sender_id);
        let message_uuid = Uuid::parse_str(&inbound_message_id(&self.owner_id, &source_id))
            .map_err(provider_error)?;

        // The upstream gate also catches ordinary prose containing numbers.
        // The accept leg's narrower predicate keeps that prose on ordinary intake.
        let verification_candidate = !matches!(
            classify_verification_reply(&msg.text),
            VerificationReply::Ordinary
        ) || security_code_in(&msg.text).is_some();
        let verification_reply =
            verification_candidate && chat_verification::looks_like_verification_code(&msg.text);

        if !permitted(env, msg.provider, &msg.sender_id) {
            if verification_reply {
                return Ok(());
            }
            self.insert_discarded(msg, &source_id, &channel, message_uuid)
                .await?;
            return Ok(());
        }

        // Voice/media without text cannot be submitted honestly:
        // normalization carries no provider file id, so the bytes
        // (and thus a transcript or stored artifact) are
        // unavailable here. Tombstone instead of fabricating.
        let has_voice = msg.attachments.iter().any(|item| item.voice);
        if msg.text.trim().is_empty() {
            tracing::warn!(
                event = "channel_media_unavailable",
                has_voice,
                "channel message has media but no text; discarded without a turn"
            );
            self.insert_discarded(msg, &source_id, &channel, message_uuid)
                .await?;
            return Ok(());
        }

        if msg.text.trim() == "/clear" {
            return self
                .accept_clear(msg, &source_id, &channel, message_uuid)
                .await;
        }

        // Native-reply resolution: quoted provider id -> sent
        // outbox row -> assistant message id.
        let reply_to = match &msg.reply_to_provider_id {
            Some(provider_id) => self.resolve_reply(provider_id).await?,
            None => None,
        };

        // Other-Nod quote drop (upstream `quotesUnknownNod` drain
        // check, 36e61cd9): a reply quoting a tagged Nod message
        // this Nod never sent belongs to the other Nod's chat —
        // answering it would start the two-Nod loop. The DB
        // outbox join above is the authority (upstream checks
        // the same join when its provider flag is set).
        if let Some(quoted) = msg.reply_to_provider_id.as_deref()
            && is_nod_message_id(quoted)
            && reply_to.is_none()
        {
            if verification_reply {
                return Ok(());
            }
            self.insert_discarded(msg, &source_id, &channel, message_uuid)
                .await?;
            return Ok(());
        }

        if verification_reply {
            return self
                .accept_verification_message(msg, &source_id, &channel, message_uuid, reply_to)
                .await;
        }

        // Approval pre-read (lib.rs submit replica): a plain reply
        // answering a waiting confirmation routes through
        // `accept_chat` in its own transaction first.
        if let Some(approvals) = &self.approvals
            && self
                .try_accept_answer(approvals, msg, &source_id, &channel, message_uuid, reply_to)
                .await?
        {
            return Ok(());
        }

        // Ordinary submit: inbox row + turn in ONE caller-owned tx.
        let mut tx = self.pool.begin().await.map_err(provider_error)?;
        let inserted = sqlx::query(
            "INSERT INTO channel_inbox(source_id, provider, account_id, sender_id, thread_id, \
             text, received_at, state, message_id, owner_id, channel, provider_reply_id, attachments) \
             VALUES($1,$2,$3,$4,$5,$6,$7,'pending',$8,$9,$10,$11,$12) \
             ON CONFLICT (source_id) DO NOTHING",
        )
        .bind(&source_id)
        .bind(msg.provider.as_str())
        .bind(&msg.account_id)
        .bind(&msg.sender_id)
        .bind(&msg.thread_id)
        .bind(&msg.text)
        .bind(received_at(msg.sent_at_secs))
        .bind(message_uuid)
        .bind(&self.owner_id)
        .bind(&channel)
        .bind(msg.reply_to_provider_id.as_deref())
        .bind(attachments_json(msg))
        .execute(tx.as_mut())
        .await
        .map_err(provider_error)?;
        if inserted.rows_affected() == 0 {
            tx.commit().await.map_err(provider_error)?;
            return Ok(());
        }
        let options = thread::SubmitUserMessageOptions {
            source_id: Some(source_id.clone()),
            channel: Some(channel),
            client_message_id: Some(message_uuid),
            reply_to_message_id: reply_to,
            ..thread::SubmitUserMessageOptions::default()
        };
        let outcome = thread::submit_user_message_on_conn(
            tx.as_mut(),
            &self.owner_id,
            &msg.text,
            &options,
            self.burst_coalesce_ms,
        )
        .await
        .map_err(|error| provider_error(format!("{error}")))?;
        if outcome.inserted {
            sqlx::query(
                "UPDATE channel_inbox SET state='submitted', turn_id=$2, message_id=$3 \
                 WHERE source_id=$1",
            )
            .bind(&source_id)
            .bind(outcome.turn_id)
            .bind(outcome.message_id)
            .execute(tx.as_mut())
            .await
            .map_err(provider_error)?;
        }
        tx.commit().await.map_err(provider_error)?;
        // Post-commit steer delivery (m1/B2): only now is the bound
        // message row durable enough for the running turn to drain.
        thread::push_steered_message(&outcome, &msg.text);
        self.events.refresh();
        self.wake.notify_waiters();
        Ok(())
    }

    async fn accept_verification_message(
        &self,
        msg: &InboundMessage,
        source_id: &str,
        channel: &str,
        message_id: Uuid,
        reply_to: Option<Uuid>,
    ) -> Result<(), TransportError> {
        let recorded: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM channel_inbox WHERE source_id=$1 AND owner_id=$2)",
        )
        .bind(source_id)
        .bind(&self.owner_id)
        .fetch_one(&self.pool)
        .await
        .map_err(provider_error)?;
        if recorded {
            return Ok(());
        }

        let mut receipt = None;
        if let (Some(payments), Some(keys)) = (&self.payments, &self.vault_keys)
            && (msg.reply_to_provider_id.is_none() || reply_to.is_some())
            && let Some((request_id, thread_id)) = self
                .channel_verification_request(channel, message_id, reply_to)
                .await?
        {
            let submit = |payment_id: Uuid,
                          turn_id: Uuid,
                          code: String|
             -> chat_verification::SubmitCodeFuture<'_> {
                Box::pin(async move {
                    payments
                        .submit_code(turn_id, &code, payment_id, &|| self.shutdown.is_cancelled())
                        .await
                })
            };
            let input = AcceptInput {
                owner_id: &self.owner_id,
                channel,
                text: &msg.text,
                client_message_id: Some(message_id),
                thread_id: Some(thread_id),
                reply_to_message_id: reply_to,
                verification_request_id: Some(request_id),
                bot_id: None,
                has_attachments: !msg.attachments.is_empty(),
                question_answer: None,
                chat_cleared_at: None,
            };
            match chat_verification::accept_verification(&self.pool, keys, &submit, &input).await {
                Ok(accepted) => receipt = accepted,
                Err(error) if error.status == StatusCode::CONFLICT => {}
                Err(_) => return Err(provider_error(chat_verification::KEY_UNAVAILABLE)),
            }
        }

        self.record_verification_outcome(msg, source_id, channel, message_id, receipt.as_ref())
            .await
    }

    /// Pin the accept call to a payment from this conversation. The accept
    /// service checks the request again under the thread lock.
    async fn channel_verification_request(
        &self,
        channel: &str,
        message_id: Uuid,
        reply_to: Option<Uuid>,
    ) -> Result<Option<(Uuid, Uuid)>, TransportError> {
        let sql = format!(
            "SELECT p.id, p.thread_id, s.message_id IS NOT NULL FROM vault_payments p \
             JOIN turns u ON u.id=p.turn_id AND u.owner_id=p.owner_id AND u.thread_id=p.thread_id \
             JOIN threads th ON th.id=p.thread_id AND th.owner_id=p.owner_id \
             LEFT JOIN chat_verification_submissions s ON s.message_id=$3 AND s.request_id=p.id::text \
             WHERE p.owner_id=$1 AND u.channel=$2 AND u.bot_id IS NULL AND th.archived_at IS NULL \
               AND (s.message_id IS NOT NULL OR (p.status='pending' AND {WAITING_CREDENTIALS_SQL} \
                 AND ($4::uuid IS NULL OR EXISTS (SELECT 1 FROM chat_verification_questions q \
                       WHERE q.message_id=$4 AND q.request_id=p.id::text)))) \
             ORDER BY (s.message_id IS NOT NULL) DESC LIMIT 2"
        );
        let matches: Vec<(Uuid, Uuid, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&self.owner_id)
            .bind(channel)
            .bind(message_id)
            .bind(reply_to)
            .fetch_all(&self.pool)
            .await
            .map_err(provider_error)?;
        // A retry after the accept commit still needs to write the inbox receipt,
        // even if its payment is no longer pending.
        Ok(match matches.as_slice() {
            [(id, thread_id, true), ..] | [(id, thread_id, false)] => Some((*id, *thread_id)),
            _ => None,
        })
    }

    async fn record_verification_outcome(
        &self,
        msg: &InboundMessage,
        source_id: &str,
        channel: &str,
        message_id: Uuid,
        receipt: Option<&VerificationReceipt>,
    ) -> Result<(), TransportError> {
        let (text, state) = receipt.map_or(("", "discarded"), |receipt| {
            (receipt.message_text.as_str(), "submitted")
        });
        let mut tx = self.pool.begin().await.map_err(provider_error)?;
        // The receipt message already belongs to the payment turn. Leaving the
        // inbox's turn_id empty keeps its source out of outbox turn discovery.
        let recorded = sqlx::query(
            "INSERT INTO channel_inbox(source_id,provider,account_id,sender_id,thread_id,text, \
             received_at,state,message_id,owner_id,channel,provider_reply_id) \
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) \
             ON CONFLICT (source_id) DO UPDATE SET text=EXCLUDED.text \
             WHERE channel_inbox.owner_id=EXCLUDED.owner_id \
               AND channel_inbox.message_id=EXCLUDED.message_id \
               AND channel_inbox.state='submitted' AND EXCLUDED.state='submitted' \
               AND channel_inbox.text=$13",
        )
        .bind(source_id)
        .bind(msg.provider.as_str())
        .bind(&msg.account_id)
        .bind(&msg.sender_id)
        .bind(&msg.thread_id)
        .bind(text)
        .bind(received_at(msg.sent_at_secs))
        .bind(state)
        .bind(message_id)
        .bind(&self.owner_id)
        .bind(channel)
        .bind(msg.reply_to_provider_id.as_deref())
        .bind(chat_verification::PENDING_TEXT)
        .execute(&mut *tx)
        .await
        .map_err(provider_error)?;
        if recorded.rows_affected() != 0 && receipt.is_none() {
            let reply_id = Uuid::new_v4();
            let thread_id = thread::active_thread_tx(&mut tx, &self.owner_id)
                .await
                .map_err(provider_error)?;
            sqlx::query(
                "INSERT INTO messages(id,owner_id,role,text,thread_id) VALUES($1,$2,'assistant',$3,$4)",
            )
            .bind(reply_id)
            .bind(&self.owner_id)
            .bind(VERIFICATION_REFUSED_TEXT)
            .bind(thread_id)
            .execute(&mut *tx)
            .await
            .map_err(provider_error)?;
            sqlx::query(
                "INSERT INTO channel_outbox(message_id,source_id,presentation) VALUES($1,$2,$3)",
            )
            .bind(reply_id)
            .bind(source_id)
            .bind(json!({"kind": "verification_refused"}))
            .execute(&mut *tx)
            .await
            .map_err(provider_error)?;
        }
        tx.commit().await.map_err(provider_error)?;
        self.events.refresh();
        self.wake.notify_waiters();
        Ok(())
    }

    async fn accept_clear(
        &self,
        msg: &InboundMessage,
        source_id: &str,
        channel: &str,
        message_uuid: Uuid,
    ) -> Result<(), TransportError> {
        let mut tx = self.pool.begin().await.map_err(provider_error)?;
        self.insert_discarded_tx(&mut tx, msg, source_id, channel, message_uuid)
            .await?;
        thread::clear_chat_context_with_message_on_conn(
            tx.as_mut(),
            &self.owner_id,
            message_uuid,
            channel,
            false,
            None,
        )
        .await
        .map_err(|error| provider_error(format!("{error}")))?;
        tx.commit().await.map_err(provider_error)?;
        self.events.refresh();
        self.wake.notify_waiters();
        Ok(())
    }

    async fn insert_discarded_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        msg: &InboundMessage,
        source_id: &str,
        channel: &str,
        message_uuid: Uuid,
    ) -> Result<(), TransportError> {
        sqlx::query(
            "INSERT INTO channel_inbox(source_id, provider, account_id, sender_id, thread_id, \
             text, received_at, state, message_id, owner_id, channel, provider_reply_id, attachments) \
             VALUES($1,$2,$3,$4,$5,$6,$7,'discarded',$8,$9,$10,$11,$12) \
             ON CONFLICT (source_id) DO NOTHING",
        )
        .bind(source_id)
        .bind(msg.provider.as_str())
        .bind(&msg.account_id)
        .bind(&msg.sender_id)
        .bind(&msg.thread_id)
        .bind(&msg.text)
        .bind(received_at(msg.sent_at_secs))
        .bind(message_uuid)
        .bind(&self.owner_id)
        .bind(channel)
        .bind(msg.reply_to_provider_id.as_deref())
        .bind(attachments_json(msg))
        .execute(tx.as_mut())
        .await
        .map_err(provider_error)?;
        Ok(())
    }

    /// Returns `true` when the pre-read consumed the message as an
    /// approval answer (inbox linked to the confirmed turn).
    #[allow(clippy::too_many_arguments)]
    async fn try_accept_answer(
        &self,
        approvals: &crate::approvals::Approvals,
        msg: &InboundMessage,
        source_id: &str,
        channel: &str,
        message_uuid: Uuid,
        reply_to: Option<Uuid>,
    ) -> Result<bool, TransportError> {
        let thread_id = thread::active_thread(&self.pool, &self.owner_id)
            .await
            .map_err(provider_error)?;
        let mut input = crate::approvals::ChatAnswerInput {
            text: msg.text.clone(),
            display_text: None,
            channel: channel.to_string(),
            thread_id,
            reply_to_message_id: reply_to,
            seen_message_id: None,
            // Channel answers are main-chat scoped (bot messages
            // never reach channel outboxes).
            bot_id: None,
            client_message_id: Some(message_uuid),
            source_id: Some(source_id.to_string()),
            has_attachments: !msg.attachments.is_empty(),
            answer: None,
            clicked: false,
        };
        if let Some(classified) = approvals
            .answer_chat(&input)
            .await
            .map_err(provider_error)?
        {
            input.answer = Some(classified);
        }
        if input.answer.is_none() {
            return Ok(false);
        }
        let mut tx = self.pool.begin().await.map_err(provider_error)?;
        thread::lock_thread(&mut tx, &self.owner_id)
            .await
            .map_err(provider_error)?;
        let accepted = approvals
            .accept_chat(&mut tx, &input)
            .await
            .map_err(provider_error)?;
        match accepted {
            Some(crate::approvals::AcceptOutcome::Confirmed {
                turn_id,
                message_id,
            }) => {
                sqlx::query(
                    "INSERT INTO channel_inbox(source_id, provider, account_id, sender_id, thread_id, \
                     text, received_at, state, turn_id, message_id, owner_id, channel, provider_reply_id, attachments) \
                     VALUES($1,$2,$3,$4,$5,$6,$7,'submitted',$8,$9,$10,$11,$12,$13) \
                     ON CONFLICT (source_id) DO NOTHING",
                )
                .bind(source_id)
                .bind(msg.provider.as_str())
                .bind(&msg.account_id)
                .bind(&msg.sender_id)
                .bind(&msg.thread_id)
                .bind(&msg.text)
                .bind(received_at(msg.sent_at_secs))
                .bind(turn_id)
                .bind(message_id)
                .bind(&self.owner_id)
                .bind(channel)
                .bind(msg.reply_to_provider_id.as_deref())
                .bind(attachments_json(msg))
                .execute(tx.as_mut())
                .await
                .map_err(provider_error)?;
                tx.commit().await.map_err(provider_error)?;
                self.events.refresh();
                self.wake.notify_waiters();
                Ok(true)
            }
            Some(crate::approvals::AcceptOutcome::Waiting { .. }) | None => {
                tx.rollback().await.ok();
                Ok(false)
            }
        }
    }

    async fn resolve_reply(
        &self,
        provider_message_id: &str,
    ) -> Result<Option<Uuid>, TransportError> {
        let row: Option<(Uuid,)> = sqlx::query_as(
            "SELECT o.message_id FROM channel_outbox o \
             JOIN channel_inbox i ON i.source_id = o.source_id \
             WHERE i.owner_id = $1 AND o.state = 'sent' \
               AND (o.provider_message_id = $2 OR o.provider_message_ids @> ARRAY[$2]) \
             LIMIT 1",
        )
        .bind(&self.owner_id)
        .bind(provider_message_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(provider_error)?;
        Ok(row.map(|(message_id,)| message_id))
    }

    async fn accept_reaction(
        &self,
        env: &BTreeMap<String, String>,
        reaction: &InboundReaction,
    ) -> Result<(), TransportError> {
        if !permitted(env, reaction.provider, &reaction.sender_id) {
            return Ok(());
        }
        let Some(emoji) = reaction.emoji.as_deref().filter(|e| !e.is_empty()) else {
            return Ok(());
        };
        let channel =
            conversation_channel(reaction.provider, &reaction.account_id, &reaction.sender_id);
        let source_id = reaction_reply_source_id(&format!(
            "{}:{}:{}",
            reaction.provider.as_str(),
            reaction.provider_message_id,
            emoji
        ));
        let options = thread::SubmitUserMessageOptions {
            source_id: Some(source_id),
            channel: Some(channel),
            ..thread::SubmitUserMessageOptions::default()
        };
        let outcome = thread::submit_user_message_with_options(
            &self.pool,
            &self.owner_id,
            emoji,
            &options,
            self.burst_coalesce_ms,
        )
        .await
        .map_err(|error| provider_error(format!("{error}")))?;
        if outcome.inserted {
            self.events.refresh();
            self.wake.notify_waiters();
        }
        Ok(())
    }

    async fn accept_approval(
        &self,
        env: &BTreeMap<String, String>,
        tap: &crate::channel_transports::InboundApproval,
    ) {
        let result = self.resolve_approval_tap(tap).await;
        self.acknowledge_tap(
            env,
            &tap.callback_id,
            &tap.thread_id,
            tap.chat_id,
            tap.bot_message_id,
            result,
        )
        .await;
    }

    async fn resolve_approval_tap(
        &self,
        tap: &crate::channel_transports::InboundApproval,
    ) -> TapResult {
        let Some(approvals) = &self.approvals else {
            return TapResult::Unavailable;
        };
        let composite = format!("{}:{}", tap.chat_id, tap.bot_message_id);
        let row: Option<(Uuid, Uuid)> = sqlx::query_as(
            "SELECT a.id, a.confirmation_message_id FROM approvals a \
             JOIN channel_outbox o ON o.message_id = a.confirmation_message_id \
             JOIN channel_inbox i ON i.source_id = o.source_id \
             WHERE i.owner_id = $1 AND a.owner_id = $1 AND o.provider_message_id = $2 \
               AND a.status = 'pending' LIMIT 1",
        )
        .bind(&self.owner_id)
        .bind(&composite)
        .fetch_optional(&self.pool)
        .await
        .ok()
        .flatten();
        let Some((approval_id, confirmation_message_id)) = row else {
            return TapResult::Unavailable;
        };
        let thread_id = match thread::active_thread(&self.pool, &self.owner_id).await {
            Ok(thread_id) => thread_id,
            Err(_) => return TapResult::Unavailable,
        };
        let channel =
            conversation_channel(ChannelProvider::Telegram, &tap.account_id, &tap.sender_id);
        let input = crate::approvals::ChatAnswerInput {
            text: if tap.approved {
                "Approve".to_string()
            } else {
                "Cancel".to_string()
            },
            display_text: None,
            channel,
            thread_id,
            reply_to_message_id: Some(confirmation_message_id),
            seen_message_id: None,
            bot_id: None,
            client_message_id: None,
            source_id: None,
            has_attachments: false,
            answer: Some(crate::approvals::AnswerSelection {
                approval_id,
                approved: Some(tap.approved),
            }),
            clicked: true,
        };
        let mut tx = match self.pool.begin().await {
            Ok(tx) => tx,
            Err(_) => return TapResult::Unavailable,
        };
        if thread::lock_thread(&mut tx, &self.owner_id).await.is_err() {
            return TapResult::Unavailable;
        }
        match approvals.accept_chat(&mut tx, &input).await {
            Ok(Some(crate::approvals::AcceptOutcome::Confirmed { .. })) => {
                if tx.commit().await.is_err() {
                    return TapResult::Unavailable;
                }
                self.events.refresh();
                self.wake.notify_waiters();
                TapResult::Recorded
            }
            Ok(_) => {
                tx.rollback().await.ok();
                TapResult::Unavailable
            }
            Err(error) => {
                tracing::error!(event = "channel_approval_tap_failed", error = %error, "approval tap failed");
                TapResult::Unavailable
            }
        }
    }

    async fn accept_interaction(
        &self,
        env: &BTreeMap<String, String>,
        tap: &crate::channel_transports::InboundInteraction,
    ) {
        let result = self.resolve_interaction_tap(tap).await;
        self.acknowledge_tap(
            env,
            &tap.callback_id,
            &tap.thread_id,
            tap.chat_id,
            tap.bot_message_id,
            result,
        )
        .await;
    }

    async fn resolve_interaction_tap(
        &self,
        tap: &crate::channel_transports::InboundInteraction,
    ) -> TapResult {
        let interaction_uuid = match Uuid::parse_str(&tap.interaction_id) {
            Ok(id) => id,
            Err(_) => return TapResult::Unavailable,
        };
        let row: Result<Option<(Uuid, Value, Value)>, _> = sqlx::query_as(
            "SELECT c.message_id, c.options, m.answer_choices FROM card_interactions c
             JOIN messages m ON m.id=c.message_id AND m.owner_id=c.owner_id AND m.thread_id=c.thread_id
             WHERE c.id=$1 AND c.owner_id=$2 AND c.status='open'
               AND (c.valid_until IS NULL OR c.valid_until > now())
               AND m.answer_choices IS NOT NULL AND m.hidden_at IS NULL",
        )
        .bind(interaction_uuid)
        .bind(&self.owner_id)
        .fetch_optional(&self.pool)
        .await;
        let (message_id, options, answer_choices) = match row {
            Ok(Some(row)) => row,
            Ok(None) => return TapResult::Unavailable,
            Err(error) => {
                tracing::error!(event = "channel_interaction_lookup_failed", %interaction_uuid, %error);
                return TapResult::Unavailable;
            }
        };
        let Some((choice_id, text)) =
            interaction_answer(&options, &answer_choices, tap.option_index)
        else {
            return TapResult::Unavailable;
        };
        let channel =
            conversation_channel(ChannelProvider::Telegram, &tap.account_id, &tap.sender_id);
        let options = thread::SubmitUserMessageOptions {
            source_id: Some(format!("interaction:{interaction_uuid}:{choice_id}")),
            channel: Some(channel),
            reply_to_message_id: Some(message_id),
            question_answer: Some(json!({ "choiceIds": [choice_id] })),
            card_choice: true,
            ..thread::SubmitUserMessageOptions::default()
        };
        match thread::submit_user_message_with_options(
            &self.pool,
            &self.owner_id,
            &text,
            &options,
            self.burst_coalesce_ms,
        )
        .await
        {
            Ok(_) => {
                self.events.refresh();
                self.wake.notify_waiters();
                TapResult::Recorded
            }
            Err(error) => {
                tracing::error!(event = "channel_interaction_tap_failed", error = %error, "interaction tap failed");
                TapResult::Unavailable
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn acknowledge_tap(
        &self,
        env: &BTreeMap<String, String>,
        callback_id: &str,
        thread_id: &str,
        chat_id: i64,
        bot_message_id: i64,
        result: TapResult,
    ) {
        let Some(config) = TelegramConfig::from_environment(env).ok().flatten() else {
            return;
        };
        let transport = TelegramTransport::new(config);
        let ack = ApprovalAck {
            callback_id: callback_id.to_string(),
            thread_id: thread_id.to_string(),
            bot_provider_message_id: format!("{chat_id}:{bot_message_id}"),
            result,
        };
        if let Err(error) = transport.acknowledge_approval(&ack).await {
            tracing::warn!(event = "channel_tap_ack_failed", error = %error, "tap acknowledgement failed");
        }
    }
}

#[async_trait::async_trait]
impl PollSink for ChannelDrain {
    async fn accept(&self, events: Vec<NormalizedUpdate>) -> Result<(), TransportError> {
        self.accept_updates(events).await
    }
}

fn interaction_answer(
    options: &Value,
    answer_choices: &Value,
    index: usize,
) -> Option<(Uuid, String)> {
    let option = options.as_array()?.get(index)?;
    let id = option
        .get("id")
        .and_then(Value::as_str)
        .or_else(|| option.as_str())?;
    let id = Uuid::parse_str(id).ok()?;
    let (choices, _) = thread::parse_answer_choices(answer_choices).ok()?;
    let selected = choices.into_iter().find(|choice| choice.id == id)?;
    Some((id, thread::choice_answer_text(&[selected])))
}

fn attachments_json(msg: &InboundMessage) -> Value {
    Value::Array(
        msg.attachments
            .iter()
            .map(|item| {
                json!({
                    "name": item.name,
                    "mimeType": item.mime_type,
                    "size": item.size,
                    "voice": item.voice,
                })
            })
            .collect(),
    )
}

#[cfg(test)]
#[path = "channel_verification_tests.rs"]
mod channel_verification_tests;

// ---- Webhook entry ------------------------------------------------

fn json_error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

/// `GET /api/webhooks/telegram`: upstream's generic channel route
/// accepts GET for every provider; the Telegram transport answers
/// 405 for non-POST (chat-sdk receive) and the channels layer
/// answers 404 when Telegram is not configured.
pub(crate) async fn telegram_webhook_get(State(state): State<AppState>) -> Response {
    let Some(drain) = ChannelDrain::from_state(&state) else {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Channel drain unavailable.",
        );
    };
    let env = match drain.environment().await {
        Ok(env) => env,
        Err(error) => {
            tracing::error!(event = "channel_webhook_env_failed", error = %error, "channel environment failed");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "Request failed.");
        }
    };
    match TelegramConfig::from_environment(&env) {
        Ok(Some(_)) => json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "This webhook method is unavailable.",
        ),
        _ => json_error(StatusCode::NOT_FOUND, "Channel is not configured."),
    }
}

async fn telegram_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(drain) = ChannelDrain::from_state(&state) else {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Channel drain unavailable.",
        );
    };
    let env = match drain.environment().await {
        Ok(env) => env,
        Err(error) => {
            tracing::error!(event = "channel_webhook_env_failed", error = %error, "channel environment failed");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "Request failed.");
        }
    };
    let config = match TelegramConfig::from_environment(&env) {
        Ok(Some(config)) => config,
        Ok(None) => {
            return json_error(StatusCode::NOT_FOUND, "Route not found.");
        }
        Err(error) => {
            tracing::warn!(event = "channel_webhook_unconfigured", error = %error, "telegram webhook not configured");
            return json_error(StatusCode::NOT_FOUND, "Route not found.");
        }
    };
    let presented = headers
        .get("x-telegram-bot-api-secret-token")
        .and_then(|value| value.to_str().ok());
    if !telegram_webhook_authorized(&config, presented) {
        return json_error(StatusCode::UNAUTHORIZED, "Invalid webhook.");
    }
    let parsed: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return Json(json!({ "ok": true })).into_response(),
    };
    let update = normalize_telegram_update(&config, &parsed);
    match drain.accept_updates(vec![update]).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(error) => {
            tracing::error!(event = "channel_webhook_accept_failed", error = %error, "channel webhook accept failed");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "Request failed.")
        }
    }
}

pub(crate) async fn whatsapp_verify(
    State(state): State<AppState>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Response {
    let query = Value::Object(
        params
            .into_iter()
            .map(|(key, value)| (key, Value::String(value)))
            .collect(),
    );
    let Some(drain) = ChannelDrain::from_state(&state) else {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Channel drain unavailable.",
        );
    };
    let env = match drain.environment().await {
        Ok(env) => env,
        Err(_) => return json_error(StatusCode::NOT_FOUND, "Route not found."),
    };
    let config = match WhatsAppConfig::from_environment(&env) {
        Ok(Some(config)) => config,
        _ => return json_error(StatusCode::NOT_FOUND, "Route not found."),
    };
    match verify_whatsapp_challenge(&config, &query) {
        Ok(challenge) => (StatusCode::OK, challenge).into_response(),
        Err(_) => json_error(StatusCode::FORBIDDEN, "Forbidden."),
    }
}

async fn whatsapp_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(drain) = ChannelDrain::from_state(&state) else {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Channel drain unavailable.",
        );
    };
    let env = match drain.environment().await {
        Ok(env) => env,
        Err(_) => return json_error(StatusCode::NOT_FOUND, "Route not found."),
    };
    let config = match WhatsAppConfig::from_environment(&env) {
        Ok(Some(config)) => config,
        _ => return json_error(StatusCode::NOT_FOUND, "Route not found."),
    };
    let signature = headers
        .get("x-hub-signature-256")
        .and_then(|value| value.to_str().ok());
    let parsed: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return Json(json!({ "ok": true })).into_response(),
    };
    let events = match normalize_whatsapp_envelope(&config, &body, signature, &parsed) {
        Ok(events) => events,
        Err(TransportError::InvalidWebhook) => {
            return json_error(StatusCode::UNAUTHORIZED, "Invalid webhook.");
        }
        Err(error) => {
            tracing::error!(event = "channel_webhook_normalize_failed", error = %error, "whatsapp normalize failed");
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, "Request failed.");
        }
    };
    match drain.accept_updates(events).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(error) => {
            tracing::error!(event = "channel_webhook_accept_failed", error = %error, "channel webhook accept failed");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "Request failed.")
        }
    }
}

/// Derived per-provider configuration for `GET /api/channels`
/// (upstream `channelConfiguration` in
/// `providers/chat-sdk/index.ts`, mediated by the Rust
/// `TelegramConfig`/`WhatsAppConfig::from_environment`).
struct ChannelDerivation {
    provider: &'static str,
    status: &'static str,
    missing: Vec<String>,
    available: Option<bool>,
    account_id: Option<String>,
    allowed_senders: Vec<String>,
}

fn telegram_missing_upstream(env: &BTreeMap<String, String>) -> Vec<String> {
    // Fallback only, for the enabled-but-`Ok(None)` corner the
    // config constructors do not produce; mirrors upstream
    // `telegramMissing` including its format pushes.
    let present = |key: &str| env.get(key).is_some_and(|value| !value.is_empty());
    let mut missing: Vec<String> = ["TELEGRAM_BOT_TOKEN", "TELEGRAM_WEBHOOK_SECRET_TOKEN"]
        .iter()
        .filter(|key| !present(key))
        .map(|key| (*key).to_string())
        .collect();
    if !present("TELEGRAM_PAIRING_EXPIRES_AT") && !present("TELEGRAM_ALLOWED_USER_ID") {
        missing.push("TELEGRAM_ALLOWED_USER_ID".to_string());
    }
    if present("TELEGRAM_ALLOWED_USER_ID")
        && !env["TELEGRAM_ALLOWED_USER_ID"]
            .chars()
            .all(|c| c.is_ascii_digit())
    {
        missing.push("TELEGRAM_ALLOWED_USER_ID".to_string());
    }
    if let Some(token) = env.get("TELEGRAM_BOT_TOKEN")
        && !token.is_empty()
        && !telegram_token_shape(token)
    {
        missing.push("TELEGRAM_BOT_TOKEN".to_string());
    }
    missing
}

fn telegram_token_shape(token: &str) -> bool {
    match token.split_once(':') {
        Some((digits, rest)) => {
            !digits.is_empty()
                && digits.chars().all(|c| c.is_ascii_digit())
                && !rest.is_empty()
                && rest
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        }
        None => false,
    }
}

fn derive_channel(provider: &'static str, env: &BTreeMap<String, String>) -> ChannelDerivation {
    let enabled_key = format!("{}_ENABLED", provider.to_uppercase());
    let enabled = env.get(&enabled_key).map(String::as_str) == Some("true");
    let base = |status: &'static str, missing: Vec<String>| ChannelDerivation {
        provider,
        status,
        missing,
        available: None,
        account_id: None,
        allowed_senders: Vec::new(),
    };
    match provider {
        "telegram" => {
            let mut derived = base("disabled", Vec::new());
            derived.account_id = env
                .get("TELEGRAM_BOT_TOKEN")
                .filter(|value| !value.is_empty())
                .map(|token| token.split(':').next().unwrap_or_default().to_string());
            derived.allowed_senders = env
                .get("TELEGRAM_ALLOWED_USER_ID")
                .filter(|value| !value.is_empty())
                .cloned()
                .into_iter()
                .collect();
            if !enabled {
                return derived;
            }
            match TelegramConfig::from_environment(env) {
                Ok(Some(config)) => {
                    derived.status = "configured";
                    derived.account_id = Some(config.account_id);
                    derived.allowed_senders = config
                        .allowed_user_id
                        .into_iter()
                        .filter(|value| !value.is_empty())
                        .collect();
                }
                Ok(None) => {
                    derived.status = "setup_required";
                    derived.missing = telegram_missing_upstream(env);
                }
                Err(TransportError::NotConfigured { missing, .. }) => {
                    derived.status = "setup_required";
                    derived.missing = missing;
                }
                Err(_) => {
                    derived.status = "setup_required";
                    derived.missing = telegram_missing_upstream(env);
                }
            }
            derived
        }
        _ => {
            let mut derived = base("disabled", Vec::new());
            let linked_mode = matches!(
                env.get("WHATSAPP_MODE").map(String::as_str),
                Some("linked" | "bot" | "self-chat")
            );
            if linked_mode {
                // Upstream linked shape (`whatsapp.ts` channel):
                // setup_required, no missing list, unavailable.
                derived.available = Some(false);
            }
            derived.account_id = env
                .get("WHATSAPP_PHONE_NUMBER_ID")
                .filter(|value| !value.is_empty())
                .cloned();
            derived.allowed_senders = env
                .get("WHATSAPP_ALLOWED_NUMBER")
                .filter(|value| !value.is_empty())
                .cloned()
                .into_iter()
                .collect();
            if !enabled {
                return derived;
            }
            if linked_mode {
                derived.status = "setup_required";
                return derived;
            }
            match WhatsAppConfig::from_environment(env) {
                Ok(Some(config)) => {
                    derived.status = "configured";
                    derived.account_id = Some(config.phone_number_id);
                    derived.allowed_senders = vec![config.allowed_number];
                }
                Ok(None) => {
                    derived.status = "setup_required";
                    derived.missing = whatsapp_missing_upstream(env);
                }
                Err(TransportError::NotConfigured { missing, .. }) => {
                    derived.status = "setup_required";
                    derived.missing = missing;
                }
                Err(_) => {
                    derived.status = "setup_required";
                    derived.missing = whatsapp_missing_upstream(env);
                }
            }
            derived
        }
    }
}

fn whatsapp_missing_upstream(env: &BTreeMap<String, String>) -> Vec<String> {
    let present = |key: &str| env.get(key).is_some_and(|value| !value.is_empty());
    let mut missing: Vec<String> = [
        "WHATSAPP_ACCESS_TOKEN",
        "WHATSAPP_APP_SECRET",
        "WHATSAPP_PHONE_NUMBER_ID",
        "WHATSAPP_VERIFY_TOKEN",
        "WHATSAPP_ALLOWED_NUMBER",
    ]
    .iter()
    .filter(|key| !present(key))
    .map(|key| (*key).to_string())
    .collect();
    let digits = |value: &str, min: usize, max: usize| {
        (min..=max).contains(&value.len()) && value.chars().all(|c| c.is_ascii_digit())
    };
    if present("WHATSAPP_ALLOWED_NUMBER") && !digits(&env["WHATSAPP_ALLOWED_NUMBER"], 7, 15) {
        missing.push("WHATSAPP_ALLOWED_NUMBER".to_string());
    }
    if present("WHATSAPP_PHONE_NUMBER_ID")
        && !env["WHATSAPP_PHONE_NUMBER_ID"]
            .chars()
            .all(|c| c.is_ascii_digit())
    {
        missing.push("WHATSAPP_PHONE_NUMBER_ID".to_string());
    }
    if env.get("WHATSAPP_POLICY_CONFIRMED").map(String::as_str) != Some("true") {
        missing.push("WHATSAPP_POLICY_CONFIRMED".to_string());
    }
    missing
}

/// `GET /api/channels` (upstream channels.ts `registerRoutes`):
/// per-provider configuration derived from the settings
/// environment, owner-link and last-message facts from the
/// inbox, plus inbox/delivery state counts. The upstream
/// drain `lastError` is not retained by the Rust supervisor
/// (it logs and continues), so `error` is `null` here.
pub async fn channels_handler(
    State(state): State<AppState>,
) -> Result<Json<Value>, crate::ApiError> {
    let pool = state.require_pool()?.clone();
    let env = match ChannelDrain::from_state(&state) {
        Some(drain) => drain
            .environment()
            .await
            .map_err(|error| crate::ApiError::internal("channels_environment", error))?,
        // No channel settings service wired: every provider
        // derives disabled from the empty environment.
        None => BTreeMap::new(),
    };
    let derivations = [
        derive_channel("telegram", &env),
        derive_channel("whatsapp", &env),
    ];
    let recent: Vec<(String, String, String, String, time::OffsetDateTime)> = sqlx::query_as(
        "SELECT provider,account_id,sender_id,channel,max(created_at) AS at \
             FROM channel_inbox WHERE owner_id=$1 AND channel IS NOT NULL \
             GROUP BY provider,account_id,sender_id,channel \
             ORDER BY max(created_at) DESC LIMIT 20",
    )
    .bind(&state.owner_id)
    .fetch_all(&pool)
    .await
    .map_err(|e| crate::ApiError::internal("channels_recent", e))?;
    let owned = |provider: &str, account_id: &str, sender_id: &str| -> bool {
        let Some(derived) = derivations.iter().find(|d| d.provider == provider) else {
            return false;
        };
        if derived.status == "disabled" {
            return false;
        }
        if !derived.allowed_senders.is_empty() && derived.account_id.is_some() {
            derived.status == "configured"
                && derived.account_id.as_deref() == Some(account_id)
                && derived
                    .allowed_senders
                    .iter()
                    .any(|sender| sender == sender_id)
        } else {
            derived.status == "setup_required"
        }
    };
    let channels: Vec<Value> = derivations
        .iter()
        .map(|derived| {
            let mut channel = json!({
                "provider": derived.provider,
                "status": derived.status,
                "missing": derived.missing,
            });
            if let Some(available) = derived.available {
                channel["available"] = json!(available);
            }
            channel["ownerLinked"] = json!(!derived.allowed_senders.is_empty());
            channel["lastMessageAt"] = recent
                .iter()
                .filter(|(provider, account_id, sender_id, _, _)| {
                    provider == derived.provider && owned(provider, account_id, sender_id)
                })
                .map(|(_, _, _, _, at)| crate::vault::iso_millis(*at))
                .next()
                .map(Value::String)
                .unwrap_or(Value::Null);
            channel
        })
        .collect();
    let inbox: Vec<(String, i32)> = sqlx::query_as(
        "SELECT state,count(*)::int AS count FROM channel_inbox WHERE owner_id=$1 GROUP BY state",
    )
    .bind(&state.owner_id)
    .fetch_all(&pool)
    .await
    .map_err(|e| crate::ApiError::internal("channels_inbox_counts", e))?;
    let deliveries: Vec<(String, i32)> = sqlx::query_as(
        "SELECT o.state,count(*)::int AS count FROM channel_outbox o \
         JOIN channel_inbox i ON i.source_id=o.source_id WHERE i.owner_id=$1 GROUP BY o.state",
    )
    .bind(&state.owner_id)
    .fetch_all(&pool)
    .await
    .map_err(|e| crate::ApiError::internal("channels_delivery_counts", e))?;
    let counts = |rows: &Vec<(String, i32)>| -> Vec<Value> {
        rows.iter()
            .map(|(state_name, count)| json!({ "state": state_name, "count": count }))
            .collect()
    };
    Ok(Json(json!({
        "channels": channels,
        "error": Value::Null,
        "inbox": counts(&inbox),
        "deliveries": counts(&deliveries),
    })))
}

/// Channel webhook routes, merged outside `require_auth` beside
/// the integrations webhooks (paths pre-exempted in `access.rs`).
/// Each handler gates on its own secret/signature before any DB
/// write beyond the drain's inbox insert; accept failures return
/// 500 so the provider retries (deduped by `source_id`).
pub fn webhook_routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/webhooks/telegram",
            axum::routing::post(telegram_webhook),
        )
        .route(
            "/api/webhooks/whatsapp",
            axum::routing::get(whatsapp_verify).post(whatsapp_webhook),
        )
        .layer(axum::extract::DefaultBodyLimit::max(256 * 1024))
}

// ---- Supervisor: hot-swap poll supervision + outbox tick --------

/// Watch the applied settings environment; on change, cancel the
/// running Telegram poll loop and rebuild from the new snapshot
/// (`RebuildingApplyHook` revision changes funnel through the
/// environment map, so map equality is the change signal here).
/// Also ticks the outbox drain every pass. Shutdown-flag gated,
/// 2 s cadence (upstream drain tick).
pub async fn run_supervisor(
    pool: PgPool,
    settings: Arc<ChannelSettings>,
    drain: Arc<ChannelDrain>,
    shutdown: Arc<AtomicBool>,
) {
    let mut previous: Option<BTreeMap<String, String>> = None;
    let mut poll_token: Option<CancellationToken> = None;
    loop {
        if shutdown.load(Ordering::SeqCst) {
            if let Some(token) = poll_token.take() {
                token.cancel();
            }
            return;
        }
        match settings.environment().await {
            Ok(env) => {
                if previous.as_ref() != Some(&env) {
                    previous = Some(env.clone());
                    if let Some(token) = poll_token.take() {
                        token.cancel();
                    }
                    match TelegramConfig::from_environment(&env) {
                        Ok(Some(config)) if config.mode == TelegramMode::Polling => {
                            let token = CancellationToken::new();
                            poll_token = Some(token.clone());
                            let sink: Arc<dyn PollSink> = drain.clone();
                            tokio::spawn(run_telegram_poll_loop(
                                pool.clone(),
                                Arc::new(TelegramTransport::new(config)),
                                token,
                                sink,
                            ));
                        }
                        Ok(_) => {}
                        Err(error) => {
                            tracing::warn!(event = "channel_supervisor_config_invalid", error = %error, "channel configuration invalid; transport absent");
                        }
                    }
                }
                if let Err(error) = drain.outbox_tick(&env).await {
                    tracing::warn!(event = "channel_outbox_tick_failed", error = %error, "outbox tick failed");
                }
            }
            Err(error) => {
                tracing::warn!(event = "channel_supervisor_env_failed", error = %format!("{error:?}"), "channel environment failed");
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[async_trait::async_trait]
impl crate::schedules::OwnerChannelPort for ChannelDrain {
    async fn owner_channel(&self, conn: &mut sqlx::PgConnection) -> (String, Option<String>) {
        let web = ("web".to_string(), None);
        let Ok(env) = self.settings.environment_on(conn).await else {
            tracing::warn!(event = "schedule_channel_settings_unavailable");
            return web;
        };
        let recent = sqlx::query_as::<_, (String, String, String, String, String)>(
            "SELECT provider,account_id,sender_id,channel,source_id FROM (
               SELECT DISTINCT ON (channel) provider,account_id,sender_id,channel,source_id,created_at
               FROM channel_inbox WHERE owner_id=$1 AND state='submitted' AND channel IS NOT NULL
                 AND thread_id=provider || ':' || sender_id
               ORDER BY channel,created_at DESC,source_id DESC
             ) recent ORDER BY created_at DESC,source_id DESC LIMIT 20")
            .bind(&self.owner_id).fetch_all(conn).await;
        let Ok(recent) = recent else {
            tracing::warn!(event = "schedule_channel_lookup_failed");
            return web;
        };
        for (provider, account, sender, channel, source) in recent {
            let Some(kind) = ChannelProvider::parse(&provider) else {
                continue;
            };
            if channel == conversation_channel(kind, &account, &sender)
                && configured_recipient(&env, kind, &account, &sender)
            {
                return (channel, Some(source));
            }
        }
        web
    }
}

fn configured_recipient(
    env: &BTreeMap<String, String>,
    kind: ChannelProvider,
    account: &str,
    sender: &str,
) -> bool {
    permitted(env, kind, sender)
        && match kind {
            ChannelProvider::Telegram => TelegramConfig::from_environment(env)
                .ok()
                .flatten()
                .is_some_and(|cfg| cfg.account_id == account),
            ChannelProvider::Whatsapp => WhatsAppConfig::from_environment(env)
                .ok()
                .flatten()
                .is_some_and(|cfg| cfg.phone_number_id == account),
        }
}

impl ChannelDrain {
    async fn delivery_files(
        &self,
        thread: Option<Uuid>,
        attachments: &Value,
    ) -> Option<Vec<crate::channel_transports::OutboundAttachment>> {
        let mut files = Vec::new();
        let mut ids = std::collections::HashSet::new();
        let mut remaining = crate::objects::FILE_BYTES;
        for item in attachments.as_array()? {
            let id = Uuid::parse_str(item.get("id")?.as_str()?).ok()?;
            if !ids.insert(id) {
                continue;
            }
            let row = crate::artifacts::read_row(&self.pool, &self.owner_id, id)
                .await
                .ok()??;
            let path = crate::artifacts::owner_directory(&self.data_root, &self.owner_id)
                .join(id.to_string());
            if row.thread_id != Some(thread?)
                || std::path::Path::new(&row.storage_path) != path
                || row.expires_at.is_some()
            {
                return None;
            }
            let size = usize::try_from(row.size).ok()?;
            remaining = remaining.checked_sub(size)?;
            let metadata = tokio::fs::symlink_metadata(&path).await.ok()?;
            if !metadata.is_file() || metadata.len() != size as u64 {
                return None;
            }
            let bytes = tokio::fs::read(&path).await.ok()?;
            if bytes.len() != size {
                return None;
            }
            files.push(crate::channel_transports::OutboundAttachment {
                name: row.name,
                mime_type: row.mime_type,
                size: i64::from(row.size),
                bytes,
            });
        }
        Some(files)
    }

    /// One outbox step: discover assistant replies to channel
    /// turns and pinned scheduled destinations, claim the
    /// oldest pending row, gate on permission/private links, post
    /// through the provider transport, and settle
    /// `sent`/`blocked`/`uncertain`. A started-but-unconfirmed
    /// post is `uncertain`, never blindly resent (startup
    /// recovery maps stale `sending` the same way). Errors are
    /// logged by the caller and retried next tick.
    async fn outbox_tick(&self, env: &BTreeMap<String, String>) -> Result<(), TransportError> {
        self.outbox_step(env, |transport, message| async move {
            transport.post(&message).await
        })
        .await
    }

    async fn outbox_step<Fut>(
        &self,
        env: &BTreeMap<String, String>,
        post: impl FnOnce(Arc<dyn MessagingTransport + 'static>, OutboundMessage) -> Fut + Send,
    ) -> Result<(), TransportError>
    where
        Fut: std::future::Future<
                Output = Result<crate::channel_transports::PostReport, TransportError>,
            > + Send,
    {
        sqlx::query(
            "INSERT INTO channel_outbox(message_id, source_id) \
             SELECT m.id, i.source_id FROM messages m \
             JOIN turns t ON t.id = m.turn_id AND t.owner_id = m.owner_id \
             JOIN channel_inbox i ON i.owner_id = m.owner_id AND i.state='submitted' \
               AND (i.turn_id=t.id OR (t.channel_source_id=i.source_id AND t.channel=i.channel \
                 AND (t.source='schedule' OR EXISTS (SELECT 1 FROM turns root WHERE root.id=t.session_id \
                    AND root.owner_id=t.owner_id AND root.source='schedule' AND root.channel_source_id=i.source_id)))) \
             WHERE m.owner_id = $1 AND m.role = 'assistant' AND m.bot_id IS NULL \
               AND m.hidden_at IS NULL AND t.bot_id IS NULL \
               AND t.channel IS NOT NULL AND t.channel <> 'web' \
             ON CONFLICT (message_id) DO NOTHING",
        )
        .bind(&self.owner_id)
        .execute(&self.pool)
        .await
        .map_err(provider_error)?;

        let claim: Option<(Uuid,)> = sqlx::query_as(
            "SELECT o.message_id FROM channel_outbox o JOIN messages m ON m.id=o.message_id \
             WHERE o.state = 'pending' AND m.owner_id=$1 AND (o.retry_at IS NULL OR o.retry_at<=now()) ORDER BY o.created_at LIMIT 1",
        )
        .bind(&self.owner_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(provider_error)?;
        let Some((message_id,)) = claim else {
            return Ok(());
        };
        let claim_id = Uuid::new_v4();
        let claimed = sqlx::query(
            "UPDATE channel_outbox SET state = 'preparing', claim_id = $2, updated_at=now() \
             WHERE message_id = $1 AND state = 'pending' AND (retry_at IS NULL OR retry_at<=now())",
        )
        .bind(message_id)
        .bind(claim_id)
        .execute(&self.pool)
        .await
        .map_err(provider_error)?;
        if claimed.rows_affected() == 0 {
            return Ok(());
        }

        type PendingPost = (
            String,
            String,
            String,
            String,
            String,
            String,
            bool,
            bool,
            bool,
            Option<String>,
            Vec<String>,
            Option<Uuid>,
            Value,
        );
        let row = sqlx::query_as::<_, PendingPost>(
            "SELECT m.text, i.provider, i.account_id, i.sender_id, i.thread_id, \
                        i.source_id, i.turn_id IS NOT DISTINCT FROM t.id AS direct, \
                        (m.hidden_at IS NULL AND m.bot_id IS NULL AND t.bot_id IS NULL \
                          AND m.owner_id=$3 AND i.owner_id=$3 AND i.state='submitted' \
                          AND (i.turn_id=t.id OR (i.source_id=t.channel_source_id AND i.channel=t.channel \
                              AND i.thread_id=i.provider || ':' || i.sender_id))) IS TRUE, \
                        i.provider='whatsapp' AND NOT EXISTS (SELECT 1 FROM channel_inbox w WHERE w.owner_id=$3 \
                          AND w.provider=i.provider AND w.account_id=i.account_id AND w.sender_id=i.sender_id \
                          AND w.received_at>now()-interval '24 hours' AND w.state='submitted'),o.parts_digest,o.provider_message_ids,m.thread_id,m.attachments \
                 FROM messages m JOIN turns t ON t.id=m.turn_id AND t.owner_id=m.owner_id \
                 JOIN channel_outbox o ON o.message_id = m.id \
                 JOIN channel_inbox i ON i.source_id = o.source_id \
                 WHERE m.id = $1 AND o.claim_id = $2",
        )
        .bind(message_id)
        .bind(claim_id)
        .bind(&self.owner_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(provider_error)?;
        let Some((
            text,
            provider,
            account_id,
            sender_id,
            thread_id,
            source_id,
            direct,
            valid,
            expired,
            digest,
            confirmed,
            message_thread,
            attachments,
        )) = row
        else {
            return Ok(());
        };
        // Provider message id rides in the source id suffix
        // (`channel:{provider}:{account}:{providerMessageId}`);
        // there is no dedicated inbox column for it.
        let user_provider_id = source_id.splitn(4, ':').nth(3).map(str::to_string);
        let provider_kind = ChannelProvider::parse(&provider);
        let blocked = match provider_kind {
            _ if !valid => Some("message_changed"),
            _ if expired => Some("reply_window_closed"),
            Some(kind) if configured_recipient(env, kind, &account_id, &sender_id) => None,
            _ => Some("channel_access_changed"),
        };
        let blocked =
            blocked.or_else(|| contains_private_link(&text).then_some("presentation_unavailable"));
        if let Some(reason) = blocked {
            sqlx::query(
                "UPDATE channel_outbox SET state = 'blocked', reason = $3, claim_id = NULL, updated_at=now() \
                 WHERE message_id = $1 AND claim_id = $2",
            )
            .bind(message_id)
            .bind(claim_id)
            .bind(reason)
            .execute(&self.pool)
            .await
            .map_err(provider_error)?;
            return Ok(());
        }
        let Some(kind) = provider_kind else {
            return Ok(());
        };
        let transport: Arc<dyn MessagingTransport> = match kind {
            ChannelProvider::Telegram => {
                let Some(config) = TelegramConfig::from_environment(env)
                    .ok()
                    .flatten()
                    .filter(|config| config.account_id == account_id)
                else {
                    return Ok(());
                };
                Arc::new(TelegramTransport::new(config).for_outbox(digest, confirmed))
            }
            ChannelProvider::Whatsapp => {
                let Some(config) = WhatsAppConfig::from_environment(env)
                    .ok()
                    .flatten()
                    .filter(|config| config.phone_number_id == account_id)
                else {
                    return Ok(());
                };
                Arc::new(WhatsAppCloudTransport::new(config))
            }
        };
        let files = self.delivery_files(message_thread, &attachments).await;
        let unavailable = files.is_none();
        let mut outbound = OutboundMessage::text_only(&thread_id, &text);
        let notice = "One or more files could not be delivered here. Open the report in Nod.";
        if let Some(files) = files {
            outbound.attachments = files;
            outbound.attachment_failure_text = Some(notice.into());
        } else {
            outbound.text_markdown = format!("{text}\n\n{notice}").trim().to_owned();
        }
        let allowed = self
            .environment()
            .await
            .is_ok_and(|current| configured_recipient(&current, kind, &account_id, &sender_id));
        let sending = sqlx::query(
            "UPDATE channel_outbox o SET state='sending',updated_at=now() FROM messages m,channel_inbox i
             WHERE o.message_id=$1 AND o.claim_id=$2 AND o.state='preparing'
             AND m.id=o.message_id AND m.owner_id=$3 AND m.hidden_at IS NULL AND m.bot_id IS NULL
             AND m.thread_id IS NOT DISTINCT FROM $4 AND m.text=$5 AND m.attachments=$6
             AND (m.thread_id IS NULL OR EXISTS (SELECT 1 FROM threads th WHERE th.id=m.thread_id AND th.owner_id=$3 AND th.archived_at IS NULL))
             AND i.source_id=o.source_id AND i.owner_id=$3 AND i.state='submitted' AND i.provider=$7
             AND i.account_id=$8 AND i.sender_id=$9 AND i.thread_id=$10 AND $11")
        .bind(message_id)
        .bind(claim_id)
        .bind(&self.owner_id)
        .bind(message_thread)
        .bind(&text)
        .bind(&attachments)
        .bind(&provider)
        .bind(&account_id)
        .bind(&sender_id)
        .bind(&thread_id)
        .bind(allowed)
        .execute(&self.pool)
        .await
        .map_err(provider_error)?;
        if sending.rows_affected() != 1 {
            sqlx::query(
                "UPDATE channel_outbox SET state='blocked',reason=$3,claim_id=NULL,updated_at=now()
                WHERE message_id=$1 AND claim_id=$2 AND state='preparing'",
            )
            .bind(message_id)
            .bind(claim_id)
            .bind(if allowed {
                "thread_changed"
            } else {
                "channel_access_changed"
            })
            .execute(&self.pool)
            .await
            .map_err(provider_error)?;
            self.events.refresh();
            return Ok(());
        }
        if direct {
            outbound.reply_to_provider_id = user_provider_id;
        }
        match post(transport, outbound).await {
            Ok(report) if !report.provider_message_ids.is_empty() => {
                let delivery = match report.approval_delivery {
                    Some(ApprovalDelivery::Buttons) => Some("buttons"),
                    Some(ApprovalDelivery::Written) => Some("written"),
                    None => None,
                };
                sqlx::query(
                    "UPDATE channel_outbox SET state=CASE WHEN $6 THEN 'blocked' ELSE 'sent' END,
                       reason=CASE WHEN $6 THEN 'presentation_unavailable' END,retry_at=NULL,parts_digest=NULL, \
                       provider_message_id = $3, provider_message_ids = $4, \
                       approval_delivery = $5, claim_id = NULL, updated_at = now() \
                     WHERE message_id = $1 AND claim_id = $2",
                )
                .bind(message_id)
                .bind(claim_id)
                .bind(report.provider_message_ids.first().cloned())
                .bind(&report.provider_message_ids)
                .bind(delivery)
                .bind(unavailable || !report.unsent.is_empty())
                .execute(&self.pool)
                .await
                .map_err(provider_error)?;
            }
            Err(TransportError::TelegramRefused {
                confirmed,
                digest,
                retry_after,
            }) => {
                let delay = retry_after
                    .filter(|secs| (0..=900).contains(secs))
                    .map(|secs| secs.max(1) as i32);
                sqlx::query(
                    "UPDATE channel_outbox SET provider_message_ids=$3,parts_digest=$4,
                       state=CASE WHEN $5::int IS NOT NULL AND refusals<8 THEN 'pending' ELSE 'blocked' END,
                       retry_at=CASE WHEN refusals<8 THEN now()+$5::int*interval '1 second' END,
                       refusals=refusals+1,reason='service_refused',claim_id=NULL,updated_at=now()
                     WHERE message_id=$1 AND claim_id=$2 AND state='sending'")
                    .bind(message_id).bind(claim_id).bind(&confirmed).bind(digest).bind(delay)
                    .execute(&self.pool).await.map_err(provider_error)?;
            }
            Err(TransportError::PresentationChanged) => {
                sqlx::query("UPDATE channel_outbox SET state='blocked',reason='message_changed',claim_id=NULL,updated_at=now()
                  WHERE message_id=$1 AND claim_id=$2 AND state='sending'")
                    .bind(message_id).bind(claim_id).execute(&self.pool).await.map_err(provider_error)?;
            }
            Ok(_) | Err(_) => {
                tracing::warn!(
                    event = "channel_outbox_post_failed",
                    "channel post unconfirmed"
                );
                sqlx::query(
                    "UPDATE channel_outbox SET state = 'uncertain', reason = 'send_not_confirmed', \
                       claim_id = NULL, updated_at = now() \
                     WHERE message_id = $1 AND claim_id = $2",
                )
                .bind(message_id)
                .bind(claim_id)
                .execute(&self.pool)
                .await
                .map_err(provider_error)?;
            }
        }
        self.events.refresh();
        Ok(())
    }
}

#[cfg(test)]
mod gap_channel_derivation_tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn telegram_disabled_has_no_missing() {
        let derived = derive_channel("telegram", &BTreeMap::new());
        assert_eq!(derived.status, "disabled");
        assert!(derived.missing.is_empty());
        assert!(!derived.account_id.is_some());
    }

    #[test]
    fn telegram_enabled_incomplete_lists_missing() {
        let derived = derive_channel(
            "telegram",
            &env(&[
                ("TELEGRAM_ENABLED", "true"),
                ("TELEGRAM_BOT_TOKEN", "123:abc"),
            ]),
        );
        assert_eq!(derived.status, "setup_required");
        assert!(
            derived
                .missing
                .contains(&"TELEGRAM_WEBHOOK_SECRET_TOKEN".to_string()),
            "{:?}",
            derived.missing
        );
        assert!(
            derived
                .missing
                .contains(&"TELEGRAM_ALLOWED_USER_ID".to_string()),
            "{:?}",
            derived.missing
        );
    }

    #[test]
    fn telegram_configured_when_complete() {
        let derived = derive_channel(
            "telegram",
            &env(&[
                ("TELEGRAM_ENABLED", "true"),
                ("TELEGRAM_BOT_TOKEN", "123:abc"),
                (
                    "TELEGRAM_WEBHOOK_SECRET_TOKEN",
                    "0123456789abcdef0123456789abcdef0123456789ab",
                ),
                ("TELEGRAM_ALLOWED_USER_ID", "999"),
            ]),
        );
        assert_eq!(derived.status, "configured");
        assert_eq!(derived.account_id.as_deref(), Some("123"));
        assert_eq!(derived.allowed_senders, vec!["999".to_string()]);
    }

    #[test]
    fn whatsapp_linked_shape_is_unavailable_setup_required() {
        let derived = derive_channel(
            "whatsapp",
            &env(&[("WHATSAPP_ENABLED", "true"), ("WHATSAPP_MODE", "linked")]),
        );
        assert_eq!(derived.status, "setup_required");
        assert_eq!(derived.available, Some(false));
        assert!(derived.missing.is_empty());
    }

    #[test]
    fn whatsapp_enabled_incomplete_lists_missing() {
        let derived = derive_channel("whatsapp", &env(&[("WHATSAPP_ENABLED", "true")]));
        assert_eq!(derived.status, "setup_required");
        assert!(
            derived
                .missing
                .contains(&"WHATSAPP_ACCESS_TOKEN".to_string())
        );
        assert!(
            derived
                .missing
                .contains(&"WHATSAPP_POLICY_CONFIRMED".to_string())
        );
    }

    /// Bot chats are web-only (upstream channels.ts): the outbox
    /// discovery never queues a bot chat's assistant reply for a
    /// messaging channel, while a main-chat reply is queued.
    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn outbox_never_queues_bot_chat_replies() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("channels-bot-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();
        let thread_id = crate::thread::active_thread(&pool, &owner).await.unwrap();

        let mut conn = pool.acquire().await.unwrap();
        let bot = crate::bots::create_bot(
            &mut conn,
            &owner,
            &crate::bots::BotProfile {
                name: "Scout".to_string(),
                job: "Checks prices.".to_string(),
                model: Some(crate::models::Selection {
                    connection_id: Uuid::new_v4(),
                    model_id: "test-model".to_string(),
                    effort: "high".to_string(),
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        drop(conn);

        async fn seed_turn(
            pool: &PgPool,
            owner: &str,
            thread_id: Uuid,
            bot_id: Option<Uuid>,
            label: &str,
        ) -> Uuid {
            let turn_id = Uuid::new_v4();
            let user_id = Uuid::new_v4();
            let assistant_id = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO turns(id,owner_id,thread_id,session_id,source,message_id,prompt,channel,bot_id,status) \
                 VALUES($1,$2,$3,$4,'user',$5,$6,'telegram:acct',$7,'succeeded')",
            )
            .bind(turn_id)
            .bind(owner)
            .bind(thread_id)
            .bind(bot_id.unwrap_or(thread_id))
            .bind(user_id)
            .bind(format!("hi {label}"))
            .bind(bot_id)
            .execute(pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id,bot_id) \
                 VALUES($1,$2,'assistant',$3,$4,$5,$6)",
            )
            .bind(assistant_id)
            .bind(owner)
            .bind(format!("reply {label}"))
            .bind(thread_id)
            .bind(turn_id)
            .bind(bot_id)
            .execute(pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO channel_inbox(source_id,provider,account_id,sender_id,thread_id,text,received_at,state,message_id,owner_id,channel,provider_reply_id,attachments,turn_id) \
                 VALUES($1,'telegram','acct','sender',$2,$3,now(),'submitted',$4,$5,'telegram:acct:sender',$6,'[]'::jsonb,$7)",
            )
            .bind(format!("telegram:acct:sender:{label}"))
            .bind(thread_id)
            .bind(format!("hi {label}"))
            .bind(user_id)
            .bind(owner)
            .bind(format!("{label}-1"))
            .bind(turn_id)
            .execute(pool)
            .await
            .unwrap();
            assistant_id
        }

        // Unique labels per run: channel_inbox.source_id is a
        // global PK, so fixed labels collide with rows left by
        // earlier runs of this test on the shared database.
        let run = Uuid::new_v4().simple().to_string();
        let bot_reply = seed_turn(&pool, &owner, thread_id, Some(bot), &format!("bot-{run}")).await;
        let main_reply = seed_turn(&pool, &owner, thread_id, None, &format!("main-{run}")).await;

        let configured = BTreeMap::from([
            ("TELEGRAM_ENABLED".to_string(), "true".to_string()),
            ("TELEGRAM_BOT_TOKEN".to_string(), "123:abc".to_string()),
            (
                "TELEGRAM_WEBHOOK_SECRET_TOKEN".to_string(),
                "0123456789abcdef0123456789abcdef0123456789ab".to_string(),
            ),
            ("TELEGRAM_ALLOWED_USER_ID".to_string(), "999".to_string()),
        ]);
        let settings = Arc::new(
            crate::channel_settings::ChannelSettings::new(
                pool.clone(),
                owner.clone(),
                None,
                Arc::new(nod_providers::ChatSdkSetupVerifier::new()),
                BTreeMap::from([(ChannelProvider::Telegram, configured.clone())]),
                Arc::new(crate::channel_settings::RebuildingApplyHook::new()),
                None,
            )
            .unwrap(),
        );
        settings.initialize().await.unwrap();
        let root = std::env::temp_dir().join(&owner);
        std::fs::create_dir(&root).unwrap();
        let drain = ChannelDrain {
            data_root: root.clone(),
            pool: pool.clone(),
            owner_id: owner.clone(),
            settings,
            approvals: None,
            payments: None,
            vault_keys: None,
            shutdown: CancellationToken::new(),
            events: crate::events::EventBus::new(),
            wake: Arc::new(Notify::new()),
            burst_coalesce_ms: 0,
        };
        drain
            .outbox_tick(&BTreeMap::new())
            .await
            .expect("outbox tick");

        let bot_queued: i64 =
            sqlx::query_scalar("SELECT count(*) FROM channel_outbox WHERE message_id=$1")
                .bind(bot_reply)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(bot_queued, 0, "bot chat replies never reach channels");
        let main_queued: i64 =
            sqlx::query_scalar("SELECT count(*) FROM channel_outbox WHERE message_id=$1")
                .bind(main_reply)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(main_queued, 1, "main chat replies still queue");
        // A scheduled reply has no inbound turn of its own. Bind it to the
        // previously selected source, then revoke access before the tick.
        let scheduled = Uuid::new_v4();
        let source = format!("telegram:acct:sender:main-{run}");
        sqlx::query("UPDATE channel_inbox SET thread_id='telegram:sender' WHERE source_id=$1")
            .bind(&source)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO turns(id,owner_id,thread_id,session_id,source,channel_source_id,prompt,channel,status) VALUES($1,$2,$3,$1,'schedule',$4,'check','telegram:acct:sender','succeeded')")
            .bind(scheduled).bind(&owner).bind(thread_id).bind(&source).execute(&pool).await.unwrap();
        let reply = Uuid::new_v4();
        sqlx::query("INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id) VALUES($1,$2,'assistant','report',$3,$4)")
            .bind(reply).bind(&owner).bind(thread_id).bind(scheduled).execute(&pool).await.unwrap();
        drain.outbox_tick(&BTreeMap::new()).await.unwrap();
        let outcome: Option<(String, String, String)> =
            sqlx::query_as("SELECT source_id,state,reason FROM channel_outbox WHERE message_id=$1")
                .bind(reply)
                .fetch_optional(&pool)
                .await
                .unwrap();
        assert_eq!(
            outcome,
            Some((
                source.clone(),
                "blocked".into(),
                "channel_access_changed".into()
            ))
        );
        use crate::schedules::OwnerChannelPort;
        let mut conn = pool.acquire().await.unwrap();
        assert_eq!(drain.owner_channel(&mut conn).await, ("web".into(), None));
        let channel = conversation_channel(ChannelProvider::Telegram, "123", "999");
        sqlx::query("UPDATE channel_inbox SET account_id='123',sender_id='999',channel=$1,thread_id='telegram:999' WHERE source_id=$2")
            .bind(&channel).bind(&source).execute(&mut *conn).await.unwrap();
        assert_eq!(
            drain.owner_channel(&mut conn).await,
            (channel.clone(), Some(source.clone()))
        );
        sqlx::query("UPDATE turns SET channel=$1 WHERE id=$2")
            .bind(channel)
            .bind(scheduled)
            .execute(&mut *conn)
            .await
            .unwrap();
        drop(conn);
        for confirmed in [true, false] {
            let id = Uuid::new_v4();
            sqlx::query("INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id) VALUES($1,$2,'assistant','report',$3,$4)")
                .bind(id).bind(&owner).bind(thread_id).bind(scheduled).execute(&pool).await.unwrap();
            drain
                .outbox_step(&configured, async |_, message| {
                    assert_eq!(message.thread_id, "telegram:999");
                    assert!(message.reply_to_provider_id.is_none());
                    if !confirmed {
                        return Err(TransportError::Unsupported("unconfirmed"));
                    }
                    Ok(crate::channel_transports::PostReport {
                        provider_message_ids: vec!["receipt".into()],
                        approval_delivery: None,
                        unsent: vec![],
                    })
                })
                .await
                .unwrap();
            drain
                .outbox_step(&configured, async |_, _| panic!("terminal post retried"))
                .await
                .unwrap();
            let state: String =
                sqlx::query_scalar("SELECT state FROM channel_outbox WHERE message_id=$1")
                    .bind(id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(state, if confirmed { "sent" } else { "uncertain" });
        }
        let id = Uuid::new_v4();
        sqlx::query("INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id) VALUES($1,$2,'assistant','report',$3,$4)")
            .bind(id).bind(&owner).bind(thread_id).bind(scheduled).execute(&pool).await.unwrap();
        drain
            .outbox_step(&configured, async |_, _| {
                Err(TransportError::TelegramRefused {
                    confirmed: vec!["999:1".into()],
                    digest: "prior".into(),
                    retry_after: Some(60),
                })
            })
            .await
            .unwrap();
        drain
            .outbox_step(&configured, async |_, _| panic!("retry too early"))
            .await
            .unwrap();
        let checkpoint: (String, Vec<String>, i32) = sqlx::query_as(
            "SELECT state,provider_message_ids,refusals FROM channel_outbox WHERE message_id=$1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(checkpoint, ("pending".into(), vec!["999:1".into()], 1));
        sqlx::query("UPDATE channel_outbox SET retry_at=now() WHERE message_id=$1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        // A changed presentation is terminal even after a rate limit.
        drain
            .outbox_step(&configured, async |_, _| {
                Err(TransportError::PresentationChanged)
            })
            .await
            .unwrap();
        let result: (String, String) =
            sqlx::query_as("SELECT state,reason FROM channel_outbox WHERE message_id=$1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(result, ("blocked".into(), "message_changed".into()));
        let file = crate::artifacts::store_upload(&pool, &root, &owner, b"a,b", "result.csv", None)
            .await
            .unwrap();
        sqlx::query("UPDATE artifacts SET thread_id=$1,expires_at=NULL WHERE id=$2")
            .bind(thread_id)
            .bind(file.id)
            .execute(&pool)
            .await
            .unwrap();
        for text in ["", "caption", "missing", "archived"] {
            let attachment = if text == "missing" {
                Uuid::new_v4()
            } else {
                file.id
            };
            let id = Uuid::new_v4();
            sqlx::query("INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id,attachments) VALUES($1,$2,'assistant',$3,$4,$5,$6)")
              .bind(id).bind(&owner).bind(text).bind(thread_id).bind(scheduled).bind(json!([{"id":attachment}])).execute(&pool).await.unwrap();
            if text == "archived" {
                sqlx::query("UPDATE threads SET archived_at=now() WHERE id=$1")
                    .bind(thread_id)
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            drain
                .outbox_step(&configured, async |_, message| {
                    assert_ne!(text, "archived");
                    if text == "missing" {
                        assert!(message.text_markdown.contains("Open the report in Nod"));
                        assert!(message.attachments.is_empty());
                    } else {
                        assert_eq!(message.text_markdown, text);
                        assert_eq!(message.attachments.len(), 1);
                        assert_eq!(message.attachments[0].bytes, b"a,b");
                    }
                    Ok(crate::channel_transports::PostReport {
                        provider_message_ids: vec!["receipt".into()],
                        approval_delivery: None,
                        unsent: vec![],
                    })
                })
                .await
                .unwrap();
            let state: String =
                sqlx::query_scalar("SELECT state FROM channel_outbox WHERE message_id=$1")
                    .bind(id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                state,
                if matches!(text, "archived" | "missing") {
                    "blocked"
                } else {
                    "sent"
                }
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}
