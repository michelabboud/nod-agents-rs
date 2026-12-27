//! Native session log semantics (Phase 4 Slice 5, plan §3.1):
//! projection, checkpoint repair on load, context restart, and the
//! over-8-MiB rebase. Semantics-not-format: entries are the port types
//! in `nod-ports::agent`; persistence (one blob per `session_id` in
//! `private_objects`, CAS append) is the server half. Postgres
//! `turns`/`messages` remain the product record; this log is the
//! model-context store only, and context edits append, never
//! rewrite stored entries.
//!
//! Repair order on load mirrors upstream `openLocalSession` +
//! `Agent.open`: complete malformed assistant entries, then drop
//! the failed segment's input (restoring the prior compaction when
//! the failed segment was compacted), then close interrupted tool
//! calls with synthetic unknown-outcome results. Every repair is
//! idempotent: a second pass appends nothing.

use nod_ports::agent::{
    ContextEdit, HistoryMessage, SessionEntry, SessionEntryKind, SessionMessage,
};

use crate::compaction::estimate_tokens_text;

/// Serialized-log size above which open rebases to a fresh log
/// keeping only current-context entries (upstream `rebaseAt`,
/// strictly greater-than; checked at open only).
pub const REBASE_AT_BYTES: usize = 8 * 1024 * 1024;

/// Session-log size reject analogue (upstream reader cap): a log
/// larger than this fails the session-open size guard.
pub const MAX_SESSION_BYTES: usize = 64 * 1024 * 1024;

/// Tool-result images kept across a rebase; earlier ones become
/// [`REMOVED_IMAGE_TEXT`] (upstream `keptImages = 4`).
pub const KEPT_TOOL_IMAGES: u32 = 4;

/// Text replacing a pruned image part during rebase.
pub const REMOVED_IMAGE_TEXT: &str = "An earlier image was removed from context…";

/// Exact synthetic result closing an interrupted tool call
/// (upstream `closeInterruptedCalls`): an unknown outcome, never a
/// silent success.
pub const UNKNOWN_OUTCOME_TEXT: &str =
    "This action was interrupted. Its outcome is unknown; check before doing it again.";

/// Exact recovery summary substituted when no prior compaction can
/// be restored after a failed segment (upstream `recoveryContext`).
pub const RECOVERY_CONTEXT: &str = "Earlier context remains in saved history or workspace \
     files. Read the source before using missing facts. Do not repeat \
     completed or uncertain actions.";

/// Audio custom-entry type whose recordings survive compaction
/// and rebase (upstream `nod-audio-input`).
pub const AUDIO_CUSTOM_TYPE: &str = "nod-audio-input";

/// Retention projection text for one audio custom entry (Gap-4
/// row 12b, upstream `audioContext`): the Rust history projection
/// is text-only, so a projected recording always reads as its
/// transcript — the entry text when present, else the details
/// `fallback`. Edited entries are handled by the caller's
/// context-edit application (upstream `context_edit` → text), and
/// native wire parts are resolved from the details file ids at
/// the provider boundary on the live-request path, never here.
/// WAV normalization itself stays SEAM-EXTERNAL (row 12d: sidecar
/// `decode` worker with the Kokoro/Whisper vendoring).
fn audio_projected_text(text: &str, details: &Option<serde_json::Value>) -> String {
    if !text.is_empty() {
        return text.to_string();
    }
    details
        .as_ref()
        .and_then(|value| value.get("fallback"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string()
}

/// One message after projection: context edits applied, pre-
/// compaction history superseded by the latest compaction summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedMessage {
    /// Source entry id (the compaction entry for a summary).
    pub entry_id: String,
    /// Turn that produced the source entry, when known.
    pub turn_id: Option<uuid::Uuid>,
    pub message: SessionMessage,
    /// True when this message is a compaction summary.
    pub is_compaction: bool,
}

fn edit_for<'a>(entries: &'a [SessionEntry], target: &str) -> Option<&'a ContextEdit> {
    entries.iter().rev().find_map(|entry| match &entry.kind {
        SessionEntryKind::ContextEdit {
            target_entry_id,
            edit,
        } if target_entry_id == target => Some(edit),
        _ => None,
    })
}

fn is_dropped(entries: &[SessionEntry], target: &str) -> bool {
    matches!(edit_for(entries, target), Some(ContextEdit::Drop))
}

/// Project the log to the messages the model sees: the latest
/// compaction entry contributes its summary (role `system`) and
/// supersedes everything before its `first_kept_entry_id`; dropped
/// entries vanish, replaced entries carry the replacement text.
/// Superseded compactions contribute nothing.
pub fn project(entries: &[SessionEntry]) -> Vec<ProjectedMessage> {
    let last_compaction = entries
        .iter()
        .rposition(|entry| matches!(entry.kind, SessionEntryKind::Compaction { .. }));
    let kept_from = match last_compaction {
        Some(index) => {
            let first_kept = match &entries[index].kind {
                SessionEntryKind::Compaction {
                    first_kept_entry_id,
                    ..
                } => first_kept_entry_id.clone(),
                _ => None,
            };
            match first_kept {
                Some(id) => entries
                    .iter()
                    .position(|entry| entry.id == id)
                    .unwrap_or(index + 1),
                None => index + 1,
            }
        }
        None => 0,
    };

    let mut projected = Vec::new();
    // First occurrence of an id wins (duplicate ids are malformed
    // upstream; projection dedups instead of rejecting the log).
    let mut seen_ids: Vec<String> = Vec::new();
    if let Some(index) = last_compaction
        && !is_dropped(entries, &entries[index].id)
    {
        seen_ids.push(entries[index].id.clone());
        if let SessionEntryKind::Compaction {
            summary,
            system_message,
            ..
        } = &entries[index].kind
        {
            if let Some(system_text) = system_message
                && !system_text.is_empty()
            {
                projected.push(ProjectedMessage {
                    entry_id: format!("{}-system", entries[index].id),
                    turn_id: entries[index].turn_id,
                    message: SessionMessage::system(system_text.clone()),
                    is_compaction: false,
                });
            }
            let mut message = SessionMessage::system(summary.clone());
            if let Some(ContextEdit::Replace { content }) = edit_for(entries, &entries[index].id) {
                message.text = content.clone();
            }
            projected.push(ProjectedMessage {
                entry_id: entries[index].id.clone(),
                turn_id: entries[index].turn_id,
                message,
                is_compaction: true,
            });
        }
    }
    for (index, entry) in entries.iter().enumerate() {
        if index < kept_from || Some(index) == last_compaction {
            continue;
        }
        if seen_ids.contains(&entry.id) {
            continue;
        }
        seen_ids.push(entry.id.clone());
        let mut message = match &entry.kind {
            SessionEntryKind::Message { message } => message.clone(),
            // Only audio custom entries project (upstream
            // `nod-audio-input`); unrelated custom padding never
            // enters model context.
            SessionEntryKind::Custom {
                custom_type,
                text,
                details,
                ..
            } if custom_type == AUDIO_CUSTOM_TYPE => {
                SessionMessage::new("custom", audio_projected_text(text, details))
            }
            _ => continue,
        };
        match edit_for(entries, &entry.id) {
            Some(ContextEdit::Drop) => continue,
            Some(ContextEdit::Replace { content }) => {
                message.text = content.clone();
                message.image_count = 0;
            }
            None => {}
        }
        projected.push(ProjectedMessage {
            entry_id: entry.id.clone(),
            turn_id: entry.turn_id,
            message,
            is_compaction: false,
        });
    }
    projected
}

/// Assemble executor history from session state. This replaces the
/// Slice 1 last-30 Postgres slice whenever the server loads a
/// session blob: the projection above is the whole model context
/// (compaction summary first, role `system`). Text-only by port
/// design: assistant entries that only carry tool calls (empty
/// text) are omitted, and tool results ride as `toolResult` texts.
pub fn history_from_entries(entries: &[SessionEntry]) -> Vec<HistoryMessage> {
    let mut history = Vec::new();
    for projected in project(entries) {
        let nod_ports::agent::SessionMessage { role, mut text, .. } = projected.message;
        if projected.is_compaction {
            let (prose, record) = crate::compaction::split_record(&text);
            if record.is_some() {
                // Owner excerpts and tool references must never acquire
                // system authority from the compaction summary.
                let offset = prose.len();
                let record = text.split_off(offset);
                if !text.is_empty() {
                    history.push(HistoryMessage { role, text });
                }
                history.push(HistoryMessage::assistant(record));
                continue;
            }
        }
        if !text.is_empty() {
            history.push(HistoryMessage { role, text });
        }
    }
    history
}

/// Whether a session log has any projected context (upstream
/// `resumed` flag input: continue-recent found a non-empty log).
pub fn has_context(entries: &[SessionEntry]) -> bool {
    !project(entries).is_empty()
}

/// Serialized size of the log in the server blob shape (one JSON
/// entry per line). Drives the rebase trigger and the size guard.
pub fn serialized_len(entries: &[SessionEntry]) -> usize {
    entries
        .iter()
        .map(|entry| {
            serde_json::to_string(entry)
                .map(|encoded| encoded.len() + 1)
                .unwrap_or(0)
        })
        .sum()
}

/// Whether open must rebase: serialized size strictly greater
/// than 8 MiB (boundary pinned by test).
pub fn needs_rebase(serialized_len: usize) -> bool {
    serialized_len > REBASE_AT_BYTES
}

/// The 64 MiB session reject analogue as a size guard for the
/// open path (upstream reader cap; the live Pi open path rebases
/// instead — in Rust the server passes this cap on blob reads).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionTooLarge {
    pub len: usize,
    pub max: usize,
}

impl std::fmt::Display for SessionTooLarge {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "session log of {} bytes exceeds the {} byte limit",
            self.len, self.max
        )
    }
}

impl std::error::Error for SessionTooLarge {}

pub fn check_session_size(serialized_len: usize) -> Result<(), SessionTooLarge> {
    if serialized_len > MAX_SESSION_BYTES {
        Err(SessionTooLarge {
            len: serialized_len,
            max: MAX_SESSION_BYTES,
        })
    } else {
        Ok(())
    }
}

/// Implicit resume, context-restart form: when `marker` (the
/// thread's `chat_restarted_at` value) has no matching entry, the
/// model context resets to a fresh log holding only the restart
/// marker; the product thread/messages survive untouched. Same
/// marker again continues the fresh log (idempotent).
pub fn ensure_context_restart(
    entries: Vec<SessionEntry>,
    marker: Option<&str>,
) -> (Vec<SessionEntry>, bool) {
    let Some(marker) = marker else {
        return (entries, false);
    };
    let present = entries.iter().any(|entry| {
        matches!(&entry.kind, SessionEntryKind::ContextRestart { marker: m } if m == marker)
    });
    if present {
        return (entries, false);
    }
    let restart = SessionEntry::new(
        format!("nod-context-restart:{marker}"),
        SessionEntryKind::ContextRestart {
            marker: marker.to_string(),
        },
    );
    (vec![restart], true)
}

/// What one [`repair_on_load`] pass appended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RepairReport {
    /// Malformed entries tombstoned by the completion pass.
    pub completed_malformed: usize,
    /// Failed-segment entries dropped from context.
    pub dropped_failed_entries: usize,
    /// A prior compaction (or recovery summary) was restored.
    pub restored_compaction: bool,
    /// Synthetic unknown-outcome results appended.
    pub closed_interrupted_calls: usize,
}

const KNOWN_ROLES: [&str; 5] = ["user", "assistant", "toolResult", "custom", "system"];

/// Completion pass: tombstone entries whose shape cannot be
/// projected faithfully — messages with an unknown role and
/// custom entries with no type. Duplicate ids need no edit:
/// projection dedups first-wins. Assistant text is always a
/// string in this model, so upstream's content-part completion
/// reduces to these shape drops; complete rows written at settle
/// need none. Projection-aware, so a second pass appends nothing.
fn complete_malformed(entries: &mut Vec<SessionEntry>) -> usize {
    let mut appended = 0usize;
    let snapshot = entries.clone();
    for (index, entry) in snapshot.iter().enumerate() {
        if is_dropped(entries, &entry.id) {
            continue;
        }
        let malformed = match &entry.kind {
            SessionEntryKind::Message { message } => !KNOWN_ROLES.contains(&message.role.as_str()),
            SessionEntryKind::Custom { custom_type, .. } => custom_type.is_empty(),
            _ => false,
        };
        if malformed {
            entries.push(SessionEntry::drop_edit(
                format!("repair-drop-{}-{index}", entry.id),
                entry.id.clone(),
            ));
            appended += 1;
        }
    }
    appended
}

/// Close unanswered calls at the end of the projected history.
/// Older waiting turns recorded the question after the calls.
/// Follow that question back to its own turn's calls. Otherwise
/// leave an aborted or failed assistant entry as-is.
pub fn close_interrupted_calls(entries: &mut Vec<SessionEntry>) -> usize {
    let projected = project(entries);
    let Some((mut assistant_index, mut assistant)) = projected
        .iter()
        .enumerate()
        .rev()
        .find(|(_, message)| message.message.role == "assistant")
    else {
        return 0;
    };
    if assistant.turn_id.is_some() && assistant.message.tool_calls.is_empty() {
        let mut preceding = projected[..assistant_index]
            .iter()
            .enumerate()
            .rev()
            .take_while(|(_, message)| message.turn_id == assistant.turn_id)
            .filter(|(_, message)| message.message.role == "assistant");
        let legacy_question = match assistant.message.stop_reason.as_deref() {
            Some("toolUse") => true,
            Some("aborted") => preceding
                .by_ref()
                .find(|(_, message)| message.message.stop_reason.as_deref() == Some("toolUse"))
                .is_some_and(|(_, message)| message.message.tool_calls.is_empty()),
            _ => false,
        };
        if legacy_question
            && let Some((index, message)) = preceding.find(|(_, message)| {
                message.message.stop_reason.as_deref() == Some("toolUse")
                    && !message.message.tool_calls.is_empty()
            })
        {
            assistant_index = index;
            assistant = message;
        }
    }
    if matches!(
        assistant.message.stop_reason.as_deref(),
        Some("aborted" | "error")
    ) {
        return 0;
    }
    let answered: Vec<&str> = projected[assistant_index + 1..]
        .iter()
        .filter(|message| message.message.role == "toolResult")
        .filter_map(|message| message.message.tool_call_id.as_deref())
        .collect();
    let mut appended = 0usize;
    for call in &assistant.message.tool_calls {
        if answered.iter().any(|id| *id == call.id) {
            continue;
        }
        let result = SessionMessage::tool_result(
            call.id.clone(),
            call.name.clone(),
            UNKNOWN_OUTCOME_TEXT,
            true,
        );
        entries.push(SessionEntry::message(
            format!("{}-synthetic-{}", assistant.entry_id, call.id),
            assistant.turn_id,
            result,
        ));
        appended += 1;
    }
    appended
}

fn raw_compaction_before(entries: &[SessionEntry], entry_id: &str) -> Option<SessionEntry> {
    let bound = entries.iter().position(|entry| entry.id == entry_id)?;
    entries[..bound]
        .iter()
        .rev()
        .find(|entry| matches!(entry.kind, SessionEntryKind::Compaction { .. }))
        .cloned()
}

/// Drop the failed segment's input (upstream `dropFailedInput`):
/// when the last projected `error` assistant sits after the last
/// answered one (`stop|toolUse|length` — `length` counts as
/// answered), tombstone every projected message in between and,
/// when that segment itself held a compaction, restore the prior
/// compaction (or the recovery summary). Returns
/// `(dropped, restored)`. Idempotent: dropped entries no longer
/// project, so the error stop disappears on the next pass.
pub fn drop_failed_input(entries: &mut Vec<SessionEntry>) -> (usize, bool) {
    // Branch scan (upstream `getBranch`): every non-dropped
    // message/custom/compaction entry in order, stop reasons from
    // the projection when the entry projects, else raw — a stop
    // superseded by a later compaction still counts as answered.
    let projected = project(entries);
    let mut branch: Vec<ProjectedMessage> = Vec::new();
    let mut branch_ids: Vec<String> = Vec::new();
    for entry in entries.iter() {
        if is_dropped(entries, &entry.id) || branch_ids.contains(&entry.id) {
            continue;
        }
        branch_ids.push(entry.id.clone());
        if let Some(message) = projected.iter().find(|m| m.entry_id == entry.id) {
            branch.push(message.clone());
            continue;
        }
        match &entry.kind {
            SessionEntryKind::Message { message } => branch.push(ProjectedMessage {
                entry_id: entry.id.clone(),
                turn_id: entry.turn_id,
                message: message.clone(),
                is_compaction: false,
            }),
            SessionEntryKind::Custom {
                custom_type,
                text,
                details,
                ..
            } if custom_type == AUDIO_CUSTOM_TYPE => {
                branch.push(ProjectedMessage {
                    entry_id: entry.id.clone(),
                    turn_id: entry.turn_id,
                    message: SessionMessage::new("custom", audio_projected_text(text, details)),
                    is_compaction: false,
                });
            }
            SessionEntryKind::Compaction { summary, .. } => {
                branch.push(ProjectedMessage {
                    entry_id: entry.id.clone(),
                    turn_id: entry.turn_id,
                    message: SessionMessage::system(summary.clone()),
                    is_compaction: true,
                });
            }
            _ => {}
        }
    }
    let failed = branch
        .iter()
        .rposition(|message| message.message.stop_reason.as_deref() == Some("error"));
    let answered = branch.iter().rposition(|message| {
        matches!(
            message.message.stop_reason.as_deref(),
            Some("stop" | "toolUse" | "length")
        )
    });
    let (Some(failed), answered) = (failed, answered) else {
        return (0, false);
    };
    if answered.is_some_and(|position| failed <= position) {
        return (0, false);
    }
    let first_dropped = answered.map_or(0, |position| position + 1);
    let segment: Vec<String> = branch[first_dropped..=failed]
        .iter()
        .filter(|message| !message.is_compaction)
        .map(|message| message.entry_id.clone())
        .collect();
    let compacted = branch[first_dropped..=failed]
        .iter()
        .any(|message| message.is_compaction);
    let mut dropped = 0usize;
    for entry_id in &segment {
        entries.push(SessionEntry::drop_edit(
            format!("drop-failed-{entry_id}"),
            entry_id.clone(),
        ));
        dropped += 1;
    }
    let mut restored = false;
    if compacted {
        let prior = answered
            .and_then(|position| raw_compaction_before(entries, &branch[position].entry_id));
        let entry = match prior {
            Some(prior_entry) => {
                let restored_id = format!("restored-{}", prior_entry.id);
                let mut restored_entry = prior_entry;
                restored_entry.id = restored_id;
                restored_entry
            }
            None => {
                let tokens_before: u64 = match answered {
                    Some(position) => branch[..=position]
                        .iter()
                        .map(|message| estimate_tokens_text(&message.message.text))
                        .sum(),
                    None => 0,
                };
                SessionEntry::compaction(
                    "restored-recovery",
                    RECOVERY_CONTEXT,
                    entries.first().map(|entry| entry.id.clone()),
                    tokens_before,
                )
            }
        };
        entries.push(entry);
        restored = true;
    }
    if dropped > 0 || restored {
        close_interrupted_calls(entries);
    }
    (dropped, restored)
}

/// Checkpoint repair on load, in upstream open order: complete
/// malformed entries, drop failed input (closing interrupted
/// calls when it changed anything), then close interrupted calls
/// again (a no-op when the segment drop already ran). Running it
/// twice yields the same entries and an empty second report.
pub fn repair_on_load(mut entries: Vec<SessionEntry>) -> (Vec<SessionEntry>, RepairReport) {
    let completed_malformed = complete_malformed(&mut entries);
    let (dropped_failed_entries, restored_compaction) = drop_failed_input(&mut entries);
    let closed = close_interrupted_calls(&mut entries);
    (
        entries,
        RepairReport {
            completed_malformed,
            dropped_failed_entries,
            restored_compaction,
            closed_interrupted_calls: closed,
        },
    )
}

fn prune_image_counts(projected: &[ProjectedMessage]) -> Vec<u32> {
    let mut kept = vec![0u32; projected.len()];
    let mut remaining = KEPT_TOOL_IMAGES;
    for (index, message) in projected.iter().enumerate().rev() {
        if message.message.role != "toolResult" {
            continue;
        }
        let keep = message.message.image_count.min(remaining);
        kept[index] = keep;
        remaining = remaining.saturating_sub(keep);
    }
    kept
}

/// Rebase keep-set (upstream `rebaseSession`): build a fresh log
/// holding only current context, in order — last two audio
/// recordings not already in context, the request-start marker,
/// then each projected entry (the pre-compaction system message
/// rides on the copied compaction entry)
/// (compaction with `first_kept` reset to none, edits baked in,
/// tool-result images pruned to the newest four), then the last
/// context-restart marker. Superseded entries, usage/custom
/// padding, and edit entries are not copied; the source log stays
/// on disk server-side. Entry ids are preserved (upstream mints
/// new file ids; ids here are log-local either way).
pub fn rebase(entries: &[SessionEntry]) -> Vec<SessionEntry> {
    let projected = project(entries);
    let context_ids: Vec<&str> = projected.iter().map(|m| m.entry_id.as_str()).collect();
    let mut rebased: Vec<SessionEntry> = Vec::new();

    let orphan_audio: Vec<&SessionEntry> = entries
        .iter()
        .filter(|entry| {
            matches!(&entry.kind, SessionEntryKind::Custom { custom_type, recording: true, .. } if custom_type == AUDIO_CUSTOM_TYPE)
                && !context_ids.contains(&entry.id.as_str())
        })
        .collect();
    for entry in orphan_audio.iter().rev().take(2).rev() {
        rebased.push((*entry).clone());
    }

    if let Some(marker) = entries
        .iter()
        .rev()
        .find(|entry| matches!(entry.kind, SessionEntryKind::RequestStart { .. }))
    {
        rebased.push(marker.clone());
    }

    // Pre-compaction system message: the compaction entry's own
    // field wins; otherwise the last system message before it.
    // It rides on the copied compaction entry (projection emits
    // it before the summary), preserving tool definitions learned
    // pre-compaction.
    let pre_compaction_system: Option<String> = if projected
        .iter()
        .any(|message| message.is_compaction)
    {
        let compaction = projected
            .iter()
            .find(|message| message.is_compaction)
            .expect("compaction present above");
        let raw = entries.iter().find(|entry| entry.id == compaction.entry_id);
        match raw.map(|entry| &entry.kind) {
            Some(SessionEntryKind::Compaction {
                system_message: Some(text),
                ..
            }) => Some(text.clone()),
            _ => {
                let bound = entries
                    .iter()
                    .position(|entry| entry.id == compaction.entry_id);
                bound.and_then(|position| {
                    entries[..position]
                        .iter()
                        .rev()
                        .find_map(|entry| match &entry.kind {
                            SessionEntryKind::Message { message } if message.role == "system" => {
                                Some(message.text.clone())
                            }
                            _ => None,
                        })
                })
            }
        }
    } else {
        None
    };

    let kept_images = prune_image_counts(&projected);
    for (index, message) in projected.iter().enumerate() {
        let raw = entries.iter().find(|entry| entry.id == message.entry_id);
        if message.is_compaction {
            if let Some(SessionEntryKind::Compaction {
                tokens_before,
                details,
                system_message,
                ..
            }) = raw.map(|entry| &entry.kind)
            {
                rebased.push(SessionEntry::new(
                    message.entry_id.clone(),
                    SessionEntryKind::Compaction {
                        summary: message.message.text.clone(),
                        first_kept_entry_id: None,
                        tokens_before: *tokens_before,
                        details: details.clone(),
                        system_message: system_message
                            .clone()
                            .or_else(|| pre_compaction_system.clone()),
                    },
                ));
            }
            continue;
        }
        match raw.map(|entry| &entry.kind) {
            Some(SessionEntryKind::Custom {
                recording: true, ..
            }) => {
                if let Some(entry) = raw {
                    rebased.push(entry.clone());
                }
            }
            Some(SessionEntryKind::Custom { .. }) => {
                rebased.push(SessionEntry::message(
                    message.entry_id.clone(),
                    message.turn_id,
                    SessionMessage::user(message.message.text.clone()),
                ));
            }
            _ => {
                let mut projected_message = message.message.clone();
                let keep = kept_images[index];
                if keep < projected_message.image_count {
                    projected_message.image_count = keep;
                    if projected_message.text.is_empty() {
                        projected_message.text = REMOVED_IMAGE_TEXT.to_string();
                    } else {
                        projected_message.text =
                            format!("{}\n{}", projected_message.text, REMOVED_IMAGE_TEXT);
                    }
                }
                rebased.push(SessionEntry::message(
                    message.entry_id.clone(),
                    message.turn_id,
                    projected_message,
                ));
            }
        }
    }

    if let Some(marker) = entries
        .iter()
        .rev()
        .find(|entry| matches!(entry.kind, SessionEntryKind::ContextRestart { .. }))
    {
        rebased.push(marker.clone());
    }
    rebased
}

#[cfg(test)]
mod tests {
    use nod_ports::agent::{COMPACTION_HISTORY_ROLE, ToolCall};

    use super::*;

    fn user(id: &str, text: &str) -> SessionEntry {
        SessionEntry::message(id, None, SessionMessage::user(text))
    }

    fn assistant(id: &str, text: &str, stop: Option<&str>) -> SessionEntry {
        SessionEntry::message(id, None, SessionMessage::assistant(text, stop))
    }

    fn texts(entries: &[SessionEntry]) -> Vec<String> {
        project(entries)
            .iter()
            .map(|message| message.message.text.clone())
            .collect()
    }

    #[test]
    fn projection_applies_compaction_edits_and_supersession() {
        let entries = vec![
            user("m1", "old question"),
            assistant("m2", "old answer", Some("stop")),
            SessionEntry::compaction("c1", "the summary", Some("m3".to_string()), 10),
            user("m3", "kept question"),
            SessionEntry::replace_edit("e1", "m3", "edited question"),
            user("m4", "dropped question"),
            SessionEntry::drop_edit("e2", "m4"),
        ];
        let projected = project(&entries);
        assert_eq!(projected.len(), 2);
        assert!(projected[0].is_compaction);
        assert_eq!(projected[0].message.role, COMPACTION_HISTORY_ROLE);
        assert_eq!(projected[0].message.text, "the summary");
        assert_eq!(projected[1].message.text, "edited question");
        assert_eq!(
            history_from_entries(&entries),
            vec![
                HistoryMessage {
                    role: "system".to_string(),
                    text: "the summary".to_string(),
                },
                HistoryMessage {
                    role: "user".to_string(),
                    text: "edited question".to_string(),
                },
            ]
        );
    }

    #[test]
    fn repair_drops_failed_segment_and_restores_prior_compaction() {
        let entries = vec![
            user("m1", "first"),
            SessionEntry::compaction("c0", "prior summary", Some("m1".to_string()), 5),
            assistant("a1", "first answer", Some("stop")),
            user("m2", "failed question"),
            SessionEntry::compaction("c1", "failed summary", Some("m2".to_string()), 9),
            assistant("a2", "", Some("error")),
        ];
        // The failed segment's own compaction must not leak: after
        // repair the prior summary is restored and m2/a2 are gone.
        let (repaired, report) = repair_on_load(entries);
        assert_eq!(report.dropped_failed_entries, 2);
        assert!(report.restored_compaction);
        assert_eq!(
            texts(&repaired),
            vec![
                "prior summary".to_string(),
                "first".to_string(),
                "first answer".to_string(),
            ]
        );
        assert!(repaired.iter().any(|entry| entry.id == "m2"));
        // Idempotent: a second pass appends nothing.
        let (again, second) = repair_on_load(repaired.clone());
        assert_eq!(again, repaired);
        assert_eq!(second, RepairReport::default());
    }

    #[test]
    fn repair_without_prior_compaction_restores_recovery_summary() {
        let entries = vec![
            user("m1", "kept"),
            assistant("a1", "kept answer", Some("stop")),
            user("m2", "failed question"),
            SessionEntry::compaction("c1", "failed summary", Some("m2".to_string()), 9),
            assistant("a2", "", Some("error")),
        ];
        let (repaired, report) = repair_on_load(entries);
        assert!(report.restored_compaction);
        let projected = project(&repaired);
        assert_eq!(projected[0].message.text, RECOVERY_CONTEXT);
        assert!(projected.iter().any(|m| m.message.text == "kept answer"));
        assert!(!projected.iter().any(|m| m.message.text == "failed summary"));
    }

    #[test]
    fn length_stop_counts_as_answered_so_error_before_it_is_kept() {
        let entries = vec![
            user("m1", "q"),
            assistant("a1", "", Some("error")),
            assistant("a2", "truncated answer", Some("length")),
        ];
        let (repaired, report) = repair_on_load(entries);
        assert_eq!(report.dropped_failed_entries, 0);
        assert!(texts(&repaired).contains(&"truncated answer".to_string()));
    }

    fn assistant_with_calls(id: &str, stop: Option<&str>) -> SessionEntry {
        let mut message = SessionMessage::assistant("", stop);
        message.tool_calls = vec![
            ToolCall {
                id: "call-1".to_string(),
                name: "read".to_string(),
                arguments: serde_json::json!({}),
            },
            ToolCall {
                id: "call-2".to_string(),
                name: "write".to_string(),
                arguments: serde_json::json!({}),
            },
        ];
        SessionEntry::message(id, None, message)
    }

    #[test]
    fn interrupted_calls_close_with_unknown_outcome_and_idempotent() {
        let entries = vec![
            user("m1", "q"),
            assistant_with_calls("a1", Some("toolUse")),
            SessionEntry::message(
                "r1",
                None,
                SessionMessage::tool_result("call-1", "read", "contents", false),
            ),
        ];
        let (repaired, report) = repair_on_load(entries);
        assert_eq!(report.closed_interrupted_calls, 1);
        let projected = project(&repaired);
        let synthetic = projected
            .iter()
            .find(|m| m.message.tool_call_id.as_deref() == Some("call-2"))
            .expect("synthetic result closes call-2");
        assert_eq!(synthetic.message.text, UNKNOWN_OUTCOME_TEXT);
        assert!(synthetic.message.is_error);
        let (again, second) = repair_on_load(repaired.clone());
        assert_eq!(again, repaired);
        assert_eq!(second, RepairReport::default());
    }

    #[test]
    fn repair_closes_a_legacy_waiting_call_after_its_question_or_stop_notice() {
        let turn_id = uuid::Uuid::new_v4();
        for stopped in [false, true] {
            let mut calls = assistant_with_calls("calls", Some("toolUse"));
            calls.turn_id = Some(turn_id);
            let mut entries = vec![
                calls,
                SessionEntry::message(
                    "update",
                    Some(turn_id),
                    SessionMessage::assistant("Draft found.", Some("toolUse")),
                ),
                SessionEntry::message(
                    "question",
                    Some(turn_id),
                    SessionMessage::assistant("Go ahead?", Some("toolUse")),
                ),
            ];
            if stopped {
                entries.push(SessionEntry::message(
                    "stopped",
                    Some(turn_id),
                    SessionMessage::assistant("Stopped.", Some("aborted")),
                ));
            }
            let (repaired, report) = repair_on_load(entries);
            assert_eq!(report.closed_interrupted_calls, 2);
            assert!(project(&repaired).iter().any(|entry| {
                entry.message.tool_call_id.as_deref() == Some("call-2")
                    && entry.message.text == UNKNOWN_OUTCOME_TEXT
            }));
            assert_eq!(repair_on_load(repaired).1, RepairReport::default());
        }
    }

    #[test]
    fn aborted_last_assistant_is_left_dangling() {
        let entries = vec![user("m1", "q"), assistant_with_calls("a1", Some("aborted"))];
        let (repaired, report) = repair_on_load(entries);
        assert_eq!(report.closed_interrupted_calls, 0);
        assert_eq!(repaired.len(), 2);
    }

    #[test]
    fn malformed_duplicate_and_unknown_role_entries_are_tombstoned() {
        let entries = vec![
            user("m1", "kept"),
            user("m1", "duplicate id"),
            SessionEntry::message("m2", None, SessionMessage::new("bogus", "bad role")),
        ];
        let (repaired, report) = repair_on_load(entries);
        // Unknown role tombstoned; duplicate id deduped by projection.
        assert_eq!(report.completed_malformed, 1);
        assert_eq!(texts(&repaired), vec!["kept".to_string()]);
        let (again, second) = repair_on_load(repaired.clone());
        assert_eq!(again, repaired);
        assert_eq!(second.completed_malformed, 0);
    }

    #[test]
    fn context_restart_resets_once_per_marker() {
        let entries = vec![user("m1", "before clear")];
        let (fresh, restarted) = ensure_context_restart(entries.clone(), Some("2026-01-01"));
        assert!(restarted);
        assert_eq!(fresh.len(), 1);
        let (continued, restarted_again) =
            ensure_context_restart(fresh.clone(), Some("2026-01-01"));
        assert!(!restarted_again);
        assert_eq!(continued, fresh);
        let (untouched, skipped) = ensure_context_restart(entries.clone(), None);
        assert!(!skipped);
        assert_eq!(untouched, entries);
    }

    #[test]
    fn rebase_boundary_is_strictly_greater_than_eight_mib() {
        assert!(!needs_rebase(REBASE_AT_BYTES));
        assert!(needs_rebase(REBASE_AT_BYTES + 1));
        assert!(check_session_size(MAX_SESSION_BYTES).is_ok());
        assert_eq!(
            check_session_size(MAX_SESSION_BYTES + 1),
            Err(SessionTooLarge {
                len: MAX_SESSION_BYTES + 1,
                max: MAX_SESSION_BYTES,
            })
        );
        let padded = vec![user("m1", &"x".repeat(REBASE_AT_BYTES))];
        assert!(serialized_len(&padded) > REBASE_AT_BYTES);
        assert!(needs_rebase(serialized_len(&padded)));
    }

    #[test]
    fn rebase_keeps_only_current_context_and_newest_images() {
        let mut entries = vec![
            user("m0", "pre-compaction padding"),
            SessionEntry::message("sys", None, SessionMessage::system("tool defs")),
            SessionEntry::compaction("c1", "summary", Some("m1".to_string()), 99),
            user("m1", "kept question"),
        ];
        for index in 0..6 {
            let mut result =
                SessionMessage::tool_result(format!("call-{index}"), "shot", "", false);
            result.image_count = 1;
            entries.push(SessionEntry::message(format!("img{index}"), None, result));
        }
        entries.push(SessionEntry::new(
            "pad",
            SessionEntryKind::Custom {
                custom_type: "synthetic-padding".to_string(),
                text: "not context".to_string(),
                recording: false,
                details: None,
            },
        ));
        entries.push(SessionEntry::new(
            "req",
            SessionEntryKind::RequestStart { at_ms: 1 },
        ));
        entries.push(SessionEntry::new(
            "restart",
            SessionEntryKind::ContextRestart {
                marker: "2026-01-01".to_string(),
            },
        ));
        let rebased = rebase(&entries);
        let projected = project(&rebased);
        // Pre-compaction system message rides before the summary.
        assert_eq!(projected[0].message.text, "tool defs");
        assert_eq!(projected[1].message.text, "summary");
        assert!(projected[1].is_compaction);
        assert_eq!(projected[2].message.text, "kept question");
        let images: Vec<&ProjectedMessage> = projected
            .iter()
            .skip(3)
            .filter(|m| m.message.role == "toolResult")
            .collect();
        assert_eq!(images.len(), 6);
        for pruned in &images[..2] {
            assert_eq!(pruned.message.image_count, 0);
            assert_eq!(pruned.message.text, REMOVED_IMAGE_TEXT);
        }
        for kept in &images[2..] {
            assert_eq!(kept.message.image_count, 1);
        }
        assert!(!texts(&rebased).contains(&"pre-compaction padding".to_string()));
        assert!(!texts(&rebased).contains(&"not context".to_string()));
        assert!(rebased.iter().any(|entry| entry.id == "req"));
        assert!(rebased.iter().any(|entry| entry.id == "restart"));
        assert!(matches!(
            rebased.last().map(|entry| &entry.kind),
            Some(SessionEntryKind::ContextRestart { .. })
        ));
    }

    #[test]
    fn audio_projection_uses_fallback_and_edits_win() {
        // Retention projection (Gap-4 row 12b): empty entry text
        // falls back to the details transcript; a context edit
        // replaces the projected text outright (upstream
        // `context_edit` handling).
        let audio = SessionEntry::audio_message(
            "a1",
            "",
            &nod_ports::agent::AgentAudioInput::new(
                vec![nod_ports::agent::AgentAudio::new("file-1", "audio/webm")],
                "fallback transcript",
            ),
            42,
        )
        .expect("valid audio payload");
        let entries = vec![audio];
        let projected = project(&entries);
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0].message.text, "fallback transcript");

        let edited = vec![
            SessionEntry::audio_message(
                "a1",
                "spoken words",
                &nod_ports::agent::AgentAudioInput::new(
                    vec![nod_ports::agent::AgentAudio::new("file-1", "audio/webm")],
                    "fallback transcript",
                ),
                42,
            )
            .expect("valid audio payload"),
            SessionEntry::replace_edit("e1", "a1", "owner correction"),
        ];
        let projected = project(&edited);
        assert_eq!(projected[0].message.text, "owner correction");
    }
}
