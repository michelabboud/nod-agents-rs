//! GPUI view layer for the desktop shell (Phase 5 slice 3, Part B).
//!
//! One window: title-bar area with connection status, a sidebar
//! naming the single server-resolved active thread (the Rust server
//! has no threads list/create — see the API research report), the
//! message list, and a compose row (single-line input adapted from
//! GPUI core's `examples/input.rs` for the pinned official channel
//! `gpui`/`gpui_platform =0.3.0`; `gpui-component` targets the
//! incompatible `gpui-pre` channel and is deliberately not used).
//!
//! Data flow: [`ChatView`] owns a [`NodClient`] and the pure
//! [`AppState`] machine from the sibling Part A modules. Async client
//! calls run on a tokio runtime owned by the view and are entered
//! with `Handle::block_on` inside `cx.background_executor().spawn`
//! (the bridge recommended by the crate research report — GPUI's
//! foreground executor never blocks on tokio). Results fold into
//! `AppState`; SSE (`GET /api/events`, desktop D1b) refetches state
//! on any event chunk, with the 5s poll kept as fallback.
//!
//! Desktop batch-3 additions in this file: approval-card buttons
//! (D1a — display-only before, now wired to
//! `NodClient::send_approval_answer`), the sidebar remote-server
//! settings section (D4 — URL + token fields persisting via
//! `save_saved_config` after a session probe), and the embedded
//! Postgres guard slot beside the server slot (D3a — held for the
//! app lifetime, shut down after the GPUI loop returns).

use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use gpui::{
    App, Bounds, ClipboardItem, Context, CursorStyle, Element, ElementId, ElementInputHandler,
    Entity, EntityInputHandler, FocusHandle, Focusable, GlobalElementId, KeyBinding, LayoutId,
    MouseButton, MouseDownEvent, MouseMoveEvent, MouseUpEvent, PaintQuad, Pixels, Point,
    ShapedLine, SharedString, Style, StyledImage, Subscription, Task, TextRun, UTF16Selection,
    UnderlineStyle, Window, WindowBounds, WindowOptions, actions, div, fill, hsla, point,
    prelude::*, px, relative, rgb, rgba, size,
};
use gpui::{Decorations, HitboxBehavior, ResizeEdge, TitlebarOptions, WindowDecorations, canvas};
use gpui_platform::application;

/// A size designed in pixels at UI scale 1, expressed in rems so it
/// follows the window's rem size (auto display scale x zoom).
fn ui_rem(px_at_scale_1: f32) -> gpui::Rems {
    gpui::rems(px_at_scale_1 / crate::state::UI_BASE_REM_PX)
}

/// A paint-time length designed in pixels at UI scale 1, scaled by
/// the window's current rem size.
fn ui_px(window: &Window, px_at_scale_1: f32) -> gpui::Pixels {
    window.rem_size() * (px_at_scale_1 / crate::state::UI_BASE_REM_PX)
}

use crate::client::{
    ApprovalAnswer, ApprovalState, ApprovalView, AttachmentView, Auth, ClientError, MessageRole,
    NodClient, StateResponse,
};
use crate::launch::{PgProcess, ServerProcess};
use crate::state::{
    ARTIFACT_MAX_BYTES, AppState, AppStatus, ConfigError, DEEPLINK_PAGES, DesktopPrefs,
    DesktopSettings, FeedbackDraft, GUEST_RUNTIME_UNAVAILABLE, ModeChoice, ModeEnv, Platform,
    RemoteConnection, SavedConfig, SetupState, StagingCache, approval_approve_label,
    approval_decline_label, approval_is_destructive, clamped_zoom, default_config_path,
    desktop_settings_to_json, feedback_mime_for_name, needs_first_run_setup,
    notification_preview_for_message, parse_app_open_path, parse_desktop_settings,
    parse_launch_args, parse_saved_config, resolve_mode, safe_download_name, saved_config_to_json,
    should_notify,
};

mod presentation;

actions!(
    nod_desktop,
    [
        Backspace,
        Delete,
        Left,
        Right,
        SelectLeft,
        SelectRight,
        SelectAll,
        Home,
        End,
        ShowCharacterPalette,
        Paste,
        Cut,
        Copy,
        Quit,
        SubmitMessage,
    ]
);

/// Poll cadence for state refetch while the window is open.
const POLL_INTERVAL: Duration = Duration::from_secs(5);

const BG_APP: u32 = 0x1e1e2e;
const BG_PANEL: u32 = 0x181825;
const BG_USER_MSG: u32 = 0x313244;
const BG_ASSISTANT_MSG: u32 = 0x252539;
const BG_INPUT: u32 = 0x313244;
const BG_ACCENT: u32 = 0x89b4fa;
const BG_DANGER: u32 = 0x883333;
const TEXT_PRIMARY: u32 = 0xcdd6f4;
const TEXT_MUTED: u32 = 0x9399b2;
const TEXT_ON_ACCENT: u32 = 0x1e1e2e;
const BORDER: u32 = 0x45475a;

fn role_label(role: MessageRole) -> &'static str {
    match role {
        MessageRole::User => "You",
        MessageRole::Assistant => "Nod",
        MessageRole::Unknown => "Unknown",
    }
}

// Older servers sent the workspace body as a preview and did not expose
// the rest of the command. Declining such a card is still safe.
fn workspace_approval_incomplete(approval: &ApprovalView) -> bool {
    approval.body_cut == Some(true) && approval.title == "Run a workspace command"
}

fn approval_state_label(state: ApprovalState) -> &'static str {
    match state {
        ApprovalState::Pending => "pending",
        ApprovalState::Working => "working",
        ApprovalState::Done => "done",
        ApprovalState::Declined => "declined",
        ApprovalState::Expired => "expired",
        ApprovalState::Uncertain => "uncertain",
        ApprovalState::Unknown => "unknown",
    }
}

/// Short display form for a thread/message id: first segment only.
fn short_id(id: &str) -> String {
    match id.split('-').next() {
        Some(first) if !first.is_empty() => first.to_string(),
        _ => id.chars().take(8).collect(),
    }
}

// ---------------------------------------------------------------------
// Text input entity, adapted from GPUI core `examples/input.rs`
// (gpui 0.3.0): single-line field with selection, clipboard actions
// and IME (`EntityInputHandler`) support. Deviations from the
// example: grapheme-cluster boundaries use `char_indices` instead of
// `unicode-segmentation` (no extra dependency; combining sequences
// move per scalar), pasted/committed newlines become spaces, and a
// `SubmitMessage` action sets `submit_requested` for the parent
// view to observe (Enter-to-send).
// ---------------------------------------------------------------------

struct TextInput {
    focus_handle: FocusHandle,
    content: SharedString,
    placeholder: SharedString,
    selected_range: Range<usize>,
    selection_reversed: bool,
    marked_range: Option<Range<usize>>,
    last_layout: Option<ShapedLine>,
    last_bounds: Option<Bounds<Pixels>>,
    is_selecting: bool,
    submit_requested: bool,
}

impl TextInput {
    fn new(cx: &mut Context<Self>) -> Self {
        Self::new_with_placeholder("Message Nod… (Enter to send)", cx)
    }

    fn new_with_placeholder(placeholder: &str, cx: &mut Context<Self>) -> Self {
        Self {
            focus_handle: cx.focus_handle(),
            content: "".into(),
            placeholder: placeholder.into(),
            selected_range: 0..0,
            selection_reversed: false,
            marked_range: None,
            last_layout: None,
            last_bounds: None,
            is_selecting: false,
            submit_requested: false,
        }
    }

    fn content_string(&self) -> String {
        self.content.to_string()
    }

    /// Windowless clear used by the parent view (no `Window` handle
    /// in observer callbacks); the field repaints on the notify.
    fn clear(&mut self, cx: &mut Context<Self>) {
        self.content = "".into();
        self.selected_range = 0..0;
        self.selection_reversed = false;
        self.marked_range = None;
        self.last_layout = None;
        cx.notify();
    }

    fn set_content(&mut self, text: &str, cx: &mut Context<Self>) {
        self.content = text.into();
        self.selected_range = self.content.len()..self.content.len();
        self.selection_reversed = false;
        self.marked_range = None;
        cx.notify();
    }

    fn take_submit_request(&mut self) -> bool {
        std::mem::replace(&mut self.submit_requested, false)
    }

    fn submit(&mut self, _: &SubmitMessage, _window: &mut Window, cx: &mut Context<Self>) {
        if !self.content.trim().is_empty() {
            self.submit_requested = true;
            cx.notify();
        }
    }

    fn left(&mut self, _: &Left, window: &mut Window, cx: &mut Context<Self>) {
        if self.selected_range.is_empty() {
            self.move_to(self.previous_boundary(self.cursor_offset()), window, cx);
        } else {
            self.move_to(self.selected_range.start, window, cx)
        }
    }

    fn right(&mut self, _: &Right, window: &mut Window, cx: &mut Context<Self>) {
        if self.selected_range.is_empty() {
            self.move_to(self.next_boundary(self.selected_range.end), window, cx);
        } else {
            self.move_to(self.selected_range.end, window, cx)
        }
    }

    fn select_left(&mut self, _: &SelectLeft, window: &mut Window, cx: &mut Context<Self>) {
        self.select_to(self.previous_boundary(self.cursor_offset()), window, cx);
    }

    fn select_right(&mut self, _: &SelectRight, window: &mut Window, cx: &mut Context<Self>) {
        self.select_to(self.next_boundary(self.cursor_offset()), window, cx);
    }

    fn select_all(&mut self, _: &SelectAll, window: &mut Window, cx: &mut Context<Self>) {
        self.move_to(0, window, cx);
        self.select_to(self.content.len(), window, cx)
    }

    fn home(&mut self, _: &Home, window: &mut Window, cx: &mut Context<Self>) {
        self.move_to(0, window, cx);
    }

    fn end(&mut self, _: &End, window: &mut Window, cx: &mut Context<Self>) {
        self.move_to(self.content.len(), window, cx);
    }

    fn backspace(&mut self, _: &Backspace, window: &mut Window, cx: &mut Context<Self>) {
        if self.selected_range.is_empty() {
            let prev = self.previous_boundary(self.cursor_offset());
            if self.cursor_offset() == prev {
                window.play_system_bell();
                return;
            }
            self.select_to(prev, window, cx)
        }
        self.replace_text_in_range(None, "", window, cx)
    }

    fn delete(&mut self, _: &Delete, window: &mut Window, cx: &mut Context<Self>) {
        if self.selected_range.is_empty() {
            let next = self.next_boundary(self.cursor_offset());
            if self.cursor_offset() == next {
                window.play_system_bell();
                return;
            }
            self.select_to(next, window, cx)
        }
        self.replace_text_in_range(None, "", window, cx)
    }

    fn on_mouse_down(
        &mut self,
        event: &MouseDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.is_selecting = true;
        window.request_virtual_keyboard();

        if event.modifiers.shift {
            self.select_to(self.index_for_mouse_position(event.position), window, cx);
        } else {
            self.move_to(self.index_for_mouse_position(event.position), window, cx)
        }
    }

    fn on_mouse_up(&mut self, _: &MouseUpEvent, _window: &mut Window, _: &mut Context<Self>) {
        self.is_selecting = false;
    }

    fn on_mouse_move(
        &mut self,
        event: &MouseMoveEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.is_selecting {
            self.select_to(self.index_for_mouse_position(event.position), window, cx);
        }
    }

    fn show_character_palette(
        &mut self,
        _: &ShowCharacterPalette,
        window: &mut Window,
        _: &mut Context<Self>,
    ) {
        window.show_character_palette();
    }

    fn paste(&mut self, _: &Paste, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(text) = cx.read_from_clipboard().and_then(|item| item.text()) {
            let text = text.replace(['\n', '\r'], " ");
            self.replace_text_in_range(None, &text, window, cx);
        }
    }

    fn copy(&mut self, _: &Copy, _: &mut Window, cx: &mut Context<Self>) {
        if !self.selected_range.is_empty() {
            cx.write_to_clipboard(ClipboardItem::new_string(
                self.content[self.selected_range.clone()].to_string(),
            ));
        }
    }

    fn cut(&mut self, _: &Cut, window: &mut Window, cx: &mut Context<Self>) {
        if !self.selected_range.is_empty() {
            cx.write_to_clipboard(ClipboardItem::new_string(
                self.content[self.selected_range.clone()].to_string(),
            ));
            self.replace_text_in_range(None, "", window, cx)
        }
    }

    fn move_to(&mut self, offset: usize, window: &Window, cx: &mut Context<Self>) {
        self.selected_range = offset..offset;
        self.selection_reversed = false;
        window.notify_text_selection_changed(&self.focus_handle);
        cx.notify()
    }

    fn cursor_offset(&self) -> usize {
        if self.selection_reversed {
            self.selected_range.start
        } else {
            self.selected_range.end
        }
    }

    fn index_for_mouse_position(&self, position: Point<Pixels>) -> usize {
        if self.content.is_empty() {
            return 0;
        }

        let (Some(bounds), Some(line)) = (self.last_bounds.as_ref(), self.last_layout.as_ref())
        else {
            return 0;
        };
        if position.y < bounds.top() {
            return 0;
        }
        if position.y > bounds.bottom() {
            return self.content.len();
        }
        line.closest_index_for_x(position.x - bounds.left())
    }

    fn select_to(&mut self, offset: usize, window: &Window, cx: &mut Context<Self>) {
        if self.selection_reversed {
            self.selected_range.start = offset
        } else {
            self.selected_range.end = offset
        };
        if self.selected_range.end < self.selected_range.start {
            self.selection_reversed = !self.selection_reversed;
            self.selected_range = self.selected_range.end..self.selected_range.start;
        }
        window.notify_text_selection_changed(&self.focus_handle);
        cx.notify()
    }

    fn offset_from_utf16(&self, offset: usize) -> usize {
        let mut utf8_offset = 0;
        let mut utf16_count = 0;

        for ch in self.content.chars() {
            if utf16_count >= offset {
                break;
            }
            utf16_count += ch.len_utf16();
            utf8_offset += ch.len_utf8();
        }

        utf8_offset
    }

    fn offset_to_utf16(&self, offset: usize) -> usize {
        let mut utf16_offset = 0;
        let mut utf8_count = 0;

        for ch in self.content.chars() {
            if utf8_count >= offset {
                break;
            }
            utf8_count += ch.len_utf8();
            utf16_offset += ch.len_utf16();
        }

        utf16_offset
    }

    fn range_to_utf16(&self, range: &Range<usize>) -> Range<usize> {
        self.offset_to_utf16(range.start)..self.offset_to_utf16(range.end)
    }

    fn range_from_utf16(&self, range_utf16: &Range<usize>) -> Range<usize> {
        self.offset_from_utf16(range_utf16.start)..self.offset_from_utf16(range_utf16.end)
    }

    fn previous_boundary(&self, offset: usize) -> usize {
        self.content
            .char_indices()
            .rev()
            .find_map(|(idx, _)| (idx < offset).then_some(idx))
            .unwrap_or(0)
    }

    fn next_boundary(&self, offset: usize) -> usize {
        self.content
            .char_indices()
            .find_map(|(idx, _)| (idx > offset).then_some(idx))
            .unwrap_or(self.content.len())
    }
}

impl EntityInputHandler for TextInput {
    fn text_for_range(
        &mut self,
        range_utf16: Range<usize>,
        actual_range: &mut Option<Range<usize>>,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<String> {
        let range = self.range_from_utf16(&range_utf16);
        actual_range.replace(self.range_to_utf16(&range));
        Some(self.content[range].to_string())
    }

    fn selected_text_range(
        &mut self,
        _ignore_disabled_input: bool,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<UTF16Selection> {
        Some(UTF16Selection {
            range: self.range_to_utf16(&self.selected_range),
            reversed: self.selection_reversed,
        })
    }

    fn set_selected_text_range(
        &mut self,
        range_utf16: Range<usize>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.selected_range = self.range_from_utf16(&range_utf16);
        self.selection_reversed = false;
        window.notify_text_selection_changed(&self.focus_handle);
        cx.notify();
    }

    fn text_length_utf16(
        &mut self,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<usize> {
        Some(self.content.encode_utf16().count())
    }

    fn marked_text_range(
        &self,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<Range<usize>> {
        self.marked_range
            .as_ref()
            .map(|range| self.range_to_utf16(range))
    }

    fn unmark_text(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.marked_range = None;
        window.notify_text_input_changed(&self.focus_handle);
        cx.notify();
    }

    fn replace_text_in_range(
        &mut self,
        range_utf16: Option<Range<usize>>,
        new_text: &str,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let new_text = new_text.replace(['\n', '\r'], " ");
        let range = range_utf16
            .as_ref()
            .map(|range_utf16| self.range_from_utf16(range_utf16))
            .or(self.marked_range.clone())
            .unwrap_or(self.selected_range.clone());

        self.content =
            (self.content[0..range.start].to_owned() + &new_text + &self.content[range.end..])
                .into();
        self.selected_range = range.start + new_text.len()..range.start + new_text.len();
        self.selection_reversed = false;
        self.marked_range.take();
        window.notify_text_input_changed(&self.focus_handle);
        cx.notify();
    }

    fn replace_and_mark_text_in_range(
        &mut self,
        range_utf16: Option<Range<usize>>,
        new_text: &str,
        new_selected_range_utf16: Option<Range<usize>>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let new_text = new_text.replace(['\n', '\r'], " ");
        let range = range_utf16
            .as_ref()
            .map(|range_utf16| self.range_from_utf16(range_utf16))
            .or(self.marked_range.clone())
            .unwrap_or(self.selected_range.clone());

        self.content =
            (self.content[0..range.start].to_owned() + &new_text + &self.content[range.end..])
                .into();
        if !new_text.is_empty() {
            self.marked_range = Some(range.start..range.start + new_text.len());
        } else {
            self.marked_range = None;
        }
        let insertion_start_utf16 = self.offset_to_utf16(range.start);
        let inserted_length_utf16 = new_text.encode_utf16().count();
        self.selected_range = new_selected_range_utf16
            .map(|selected| {
                self.range_from_utf16(
                    &(insertion_start_utf16 + selected.start.min(inserted_length_utf16)
                        ..insertion_start_utf16 + selected.end.min(inserted_length_utf16)),
                )
            })
            .unwrap_or_else(|| range.start + new_text.len()..range.start + new_text.len());
        self.selection_reversed = false;

        window.notify_text_input_changed(&self.focus_handle);
        cx.notify();
    }

    fn bounds_for_range(
        &mut self,
        range_utf16: Range<usize>,
        bounds: Bounds<Pixels>,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<Bounds<Pixels>> {
        let last_layout = self.last_layout.as_ref()?;
        if last_layout.text != self.content {
            return None;
        }
        let range = self.range_from_utf16(&range_utf16);
        Some(Bounds::from_corners(
            point(
                bounds.left() + last_layout.x_for_index(range.start),
                bounds.top(),
            ),
            point(
                bounds.left() + last_layout.x_for_index(range.end),
                bounds.bottom(),
            ),
        ))
    }

    fn selection_bounds_for_range(
        &mut self,
        range_utf16: Range<usize>,
        bounds: Bounds<Pixels>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Vec<Bounds<Pixels>> {
        self.bounds_for_range(range_utf16, bounds, window, cx)
            .into_iter()
            .collect()
    }

    fn character_index_for_point(
        &mut self,
        point: gpui::Point<Pixels>,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) -> Option<usize> {
        let line_point = self.last_bounds?.localize(&point)?;
        let last_layout = self.last_layout.as_ref()?;

        if last_layout.text != self.content {
            return None;
        }
        let utf8_index = last_layout.closest_index_for_x(line_point.x);
        Some(self.offset_to_utf16(utf8_index))
    }
}

struct TextElement {
    input: Entity<TextInput>,
}

struct PrepaintState {
    line: Option<ShapedLine>,
    cursor: Option<PaintQuad>,
    selection: Option<PaintQuad>,
}

impl Element for TextElement {
    type RequestLayoutState = ();
    type PrepaintState = PrepaintState;

    fn id(&self) -> Option<ElementId> {
        None
    }

    fn source_location(&self) -> Option<&'static core::panic::Location<'static>> {
        None
    }

    fn request_layout(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&gpui::InspectorElementId>,
        window: &mut Window,
        cx: &mut App,
    ) -> (LayoutId, Self::RequestLayoutState) {
        let mut style = Style::default();
        style.size.width = relative(1.).into();
        style.size.height = window.line_height().into();
        (window.request_layout(style, [], cx), ())
    }

    fn prepaint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&gpui::InspectorElementId>,
        bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        window: &mut Window,
        cx: &mut App,
    ) -> Self::PrepaintState {
        let input = self.input.read(cx);
        let content = input.content.clone();
        let selected_range = input.selected_range.clone();
        let cursor = input.cursor_offset();
        let style = window.text_style();

        let (display_text, text_color) = if content.is_empty() {
            (input.placeholder.clone(), hsla(0., 0., 1., 0.35))
        } else {
            (content, style.color)
        };

        let run = TextRun {
            len: display_text.len(),
            font: style.font(),
            color: text_color,
            background_color: None,
            underline: None,
            strikethrough: None,
        };
        let runs = if let Some(marked_range) = input.marked_range.as_ref() {
            vec![
                TextRun {
                    len: marked_range.start,
                    ..run.clone()
                },
                TextRun {
                    len: marked_range.end - marked_range.start,
                    underline: Some(UnderlineStyle {
                        color: Some(run.color),
                        thickness: ui_px(window, 1.0),
                        wavy: false,
                    }),
                    ..run.clone()
                },
                TextRun {
                    len: display_text.len() - marked_range.end,
                    ..run
                },
            ]
            .into_iter()
            .filter(|run| run.len > 0)
            .collect()
        } else {
            vec![run]
        };

        let font_size = style.font_size.to_pixels(window.rem_size());
        let line = window
            .text_system()
            .shape_line(display_text, font_size, &runs, None);

        let cursor_pos = line.x_for_index(cursor);
        let (selection, cursor) = if selected_range.is_empty() {
            (
                None,
                Some(fill(
                    Bounds::new(
                        point(bounds.left() + cursor_pos, bounds.top()),
                        size(ui_px(window, 2.), bounds.bottom() - bounds.top()),
                    ),
                    rgb(BG_ACCENT),
                )),
            )
        } else {
            (
                Some(fill(
                    Bounds::from_corners(
                        point(
                            bounds.left() + line.x_for_index(selected_range.start),
                            bounds.top(),
                        ),
                        point(
                            bounds.left() + line.x_for_index(selected_range.end),
                            bounds.bottom(),
                        ),
                    ),
                    rgba(0x3311ff30),
                )),
                None,
            )
        };
        PrepaintState {
            line: Some(line),
            cursor,
            selection,
        }
    }

    fn paint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&gpui::InspectorElementId>,
        bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        prepaint: &mut Self::PrepaintState,
        window: &mut Window,
        cx: &mut App,
    ) {
        let focus_handle = self.input.read(cx).focus_handle.clone();
        window.handle_input(
            &focus_handle,
            ElementInputHandler::new(bounds, self.input.clone()),
            cx,
        );
        if let Some(selection) = prepaint.selection.take() {
            window.paint_quad(selection)
        }
        let line = prepaint.line.take().unwrap();
        line.paint(
            bounds.origin,
            window.line_height(),
            gpui::TextAlign::Left,
            None,
            window,
            cx,
        )
        .unwrap();

        if focus_handle.is_focused(window)
            && let Some(cursor) = prepaint.cursor.take()
        {
            window.paint_quad(cursor);
        }

        self.input.update(cx, |input, _cx| {
            input.last_layout = Some(line);
            input.last_bounds = Some(bounds);
        });
    }
}

impl Render for TextInput {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .flex()
            .key_context("TextInput")
            .track_focus(&self.focus_handle(cx))
            .cursor(CursorStyle::IBeam)
            .on_action(cx.listener(Self::submit))
            .on_action(cx.listener(Self::backspace))
            .on_action(cx.listener(Self::delete))
            .on_action(cx.listener(Self::left))
            .on_action(cx.listener(Self::right))
            .on_action(cx.listener(Self::select_left))
            .on_action(cx.listener(Self::select_right))
            .on_action(cx.listener(Self::select_all))
            .on_action(cx.listener(Self::home))
            .on_action(cx.listener(Self::end))
            .on_action(cx.listener(Self::show_character_palette))
            .on_action(cx.listener(Self::paste))
            .on_action(cx.listener(Self::cut))
            .on_action(cx.listener(Self::copy))
            .on_mouse_down(MouseButton::Left, cx.listener(Self::on_mouse_down))
            .on_mouse_up(MouseButton::Left, cx.listener(Self::on_mouse_up))
            .on_mouse_up_out(MouseButton::Left, cx.listener(Self::on_mouse_up))
            .on_mouse_move(cx.listener(Self::on_mouse_move))
            .text_color(rgb(TEXT_PRIMARY))
            .line_height(ui_rem(22.))
            .text_size(ui_rem(15.))
            .child(
                div()
                    .h(ui_rem(38.))
                    .w_full()
                    .px(ui_rem(12.))
                    .py(ui_rem(8.))
                    .rounded_md()
                    .bg(rgb(BG_INPUT))
                    .border_1()
                    .border_color(rgb(BORDER))
                    .child(TextElement { input: cx.entity() }),
            )
    }
}

impl Focusable for TextInput {
    fn focus_handle(&self, _: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

// ---------------------------------------------------------------------
// Chat view: owns the Part A client + state machine, the compose
// input entity, and the tokio runtime bridging async HTTP calls
// into GPUI tasks.
// ---------------------------------------------------------------------

struct BootOutcome {
    session: Result<crate::client::Session, ClientError>,
    configuration: Result<nod_shared::Configuration, ClientError>,
    state: Result<StateResponse, ClientError>,
}

enum PresentationImage {
    Loading,
    Loaded(Arc<gpui::Image>),
    Failed(String),
}

async fn boot(client: &NodClient) -> BootOutcome {
    match client.fetch_session().await {
        Err(e) => BootOutcome {
            session: Err(e),
            configuration: Err(ClientError::Transport("skipped".into())),
            state: Err(ClientError::Transport("skipped".into())),
        },
        Ok(session) => {
            let configuration = client.fetch_configuration().await;
            let state = client.fetch_state().await;
            BootOutcome {
                session: Ok(session),
                configuration,
                state,
            }
        }
    }
}

pub struct ChatView {
    /// `None` until a local launch succeeds (or forever in a failed
    /// config seed, where Retry re-resolves). Every async entry
    /// point guards on this, so pre-launch UI actions are no-ops.
    client: Option<NodClient>,
    /// Launch mode chosen at startup; retry dispatches on it.
    mode: ModeChoice,
    /// Shared owner slot for the spawned local server. The master
    /// clone lives in [`run`]'s closure (app lifetime); this view
    /// holds a clone so a successful relaunch can deposit the new
    /// process (dropping the previous one kills its child).
    server_slot: Arc<Mutex<Option<ServerProcess>>>,
    /// Shared owner slot for the embedded Postgres child (D3a).
    /// Same lifetime contract as `server_slot`: the master clone
    /// lives in [`run`]'s closure; a relaunch deposit replaces
    /// (and thereby stops) the previous database.
    pg_slot: Arc<Mutex<Option<PgProcess>>>,
    runtime: Arc<tokio::runtime::Runtime>,
    state: AppState,
    input: Entity<TextInput>,
    /// Remote-server settings fields (D4 sidebar section). Read
    /// only on Save; no observer (Enter here does not send chat).
    remote_url_input: Entity<TextInput>,
    remote_token_input: Entity<TextInput>,
    _input_observer: Subscription,
    _poll_task: Option<Task<()>>,
    /// SSE refetch task (D1b). `None` until a client exists;
    /// reset when the client is replaced (remote save / local
    /// relaunch) so the stream follows the current server.
    _events_task: Option<Task<()>>,
    refreshing: bool,
    refresh_requested: bool,
    launching: bool,
    loading_older: bool,
    /// Desktop preferences store (D11); persisted with the
    /// connection config as one version-2 settings file.
    prefs: DesktopPrefs,
    /// Settings file path (`config.json`), captured at build so
    /// later env changes cannot redirect writes.
    config_path: PathBuf,
    /// Directory holding the D15 lockfile + IPC request file
    /// (the settings file's parent directory).
    instance_dir: PathBuf,
    /// First-run setup machine (D5); active only on a true
    /// first run (see `state::needs_first_run_setup`).
    setup: SetupState,
    /// Sidebar SETTINGS section expanded (D11).
    show_settings: bool,
    /// Feedback dialog panel visible (D14).
    show_feedback: bool,
    feedback_input: Entity<TextInput>,
    feedback_draft: FeedbackDraft,
    feedback_attachment_name: Option<String>,
    _feedback_observer: Subscription,
    /// Assistant message ids already seen by the notification
    /// watcher (D6), so a refetch never re-notifies history.
    seen_assistant: std::collections::HashSet<uuid::Uuid>,
    /// Downloaded-artifact staging (D12), FIFO-capped.
    staging: StagingCache,
    presentation_image: Option<(uuid::Uuid, PresentationImage)>,
    presentation_image_task: Option<Task<()>>,
    /// System tray (D7); `None` when construction failed or in
    /// headless tests (failure is logged, never faked).
    tray: Option<crate::platform::Tray>,
    /// Keep-awake hold (D7), driven by `prefs.keep_awake` and
    /// the engine-working (sending) signal.
    keep_awake: crate::platform::KeepAwake,
}

impl ChatView {
    pub fn new(client: NodClient, cx: &mut Context<Self>) -> Self {
        Self::build(
            Some(client),
            ModeChoice::Local,
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            AppState::new(),
            true,
            DesktopPrefs::default(),
            false,
            None,
            PathBuf::from("config.json"),
            cx,
        )
    }

    fn with_initial_state(client: NodClient, state: AppState, cx: &mut Context<Self>) -> Self {
        Self::build(
            Some(client),
            ModeChoice::Local,
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            state,
            false,
            DesktopPrefs::default(),
            false,
            None,
            PathBuf::from("config.json"),
            cx,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        client: Option<NodClient>,
        mode: ModeChoice,
        server_slot: Arc<Mutex<Option<ServerProcess>>>,
        pg_slot: Arc<Mutex<Option<PgProcess>>>,
        state: AppState,
        start_background: bool,
        prefs: DesktopPrefs,
        first_run: bool,
        initial_path: Option<String>,
        config_path: PathBuf,
        cx: &mut Context<Self>,
    ) -> Self {
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("nod-desktop: tokio runtime"),
        );
        let input = cx.new(TextInput::new);
        let input_observer = cx.observe(&input, |this, input_entity, cx| {
            let submitted = input_entity.update(cx, |t, _cx| t.take_submit_request());
            if submitted {
                this.send_draft(cx);
            } else {
                let content = input_entity.read(cx).content_string();
                this.state.set_draft(content);
            }
        });
        let remote_url_input =
            cx.new(|cx| TextInput::new_with_placeholder("Remote server URL", cx));
        let remote_token_input = cx.new(|cx| TextInput::new_with_placeholder("Remote token", cx));
        let feedback_input =
            cx.new(|cx| TextInput::new_with_placeholder("Describe the problem or suggestion…", cx));
        let feedback_observer = cx.observe(&feedback_input, |this, input_entity, cx| {
            let content = input_entity.read(cx).content_string();
            this.feedback_draft.set_text(content);
        });
        let needs_local_launch = matches!(mode, ModeChoice::Local) && client.is_none();
        let instance_dir = config_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        let tray = if start_background {
            match crate::platform::Tray::new() {
                Ok(tray) => Some(tray),
                Err(error) => {
                    eprintln!("nod-desktop: {error}");
                    None
                }
            }
        } else {
            None
        };
        let show_settings = initial_path
            .as_deref()
            .is_some_and(|path| path.starts_with("/settings"));
        let mut view = Self {
            client,
            mode,
            server_slot,
            pg_slot,
            runtime,
            state,
            input,
            remote_url_input,
            remote_token_input,
            _input_observer: input_observer,
            _poll_task: None,
            _events_task: None,
            refreshing: false,
            refresh_requested: false,
            launching: false,
            loading_older: false,
            prefs,
            config_path,
            instance_dir,
            setup: if first_run {
                SetupState::new()
            } else {
                let mut done = SetupState::new();
                done.mark_ready();
                done
            },
            show_settings,
            show_feedback: false,
            feedback_input,
            feedback_draft: FeedbackDraft::new(),
            feedback_attachment_name: None,
            _feedback_observer: feedback_observer,
            seen_assistant: std::collections::HashSet::new(),
            staging: StagingCache::new(),
            presentation_image: None,
            presentation_image_task: None,
            tray,
            keep_awake: crate::platform::KeepAwake::new(),
        };
        if let Some(path) = &initial_path
            && let Some(id) = path.strip_prefix("/prepared/")
            && let Ok(uuid) = id.parse()
        {
            view.state.request_scroll_to(uuid);
        }
        if start_background {
            // First run (D5) holds the launch until the user
            // confirms the setup panel; every other boot is
            // unchanged.
            if needs_local_launch && !view.setup.is_active() {
                view.launch_local(cx);
            } else if view.client.is_some() {
                view.refresh_all(cx);
            }
            view.start_events_task(cx);
            let poll_task = cx.spawn(async move |this, cx| {
                loop {
                    cx.background_executor().timer(POLL_INTERVAL).await;
                    let updated = this.update(cx, |view, cx| {
                        view.poll_background(cx);
                        view.refresh_state(cx);
                    });
                    if updated.is_err() {
                        break;
                    }
                }
            });
            view._poll_task = Some(poll_task);
        }
        view
    }

    fn handle(&self) -> tokio::runtime::Handle {
        self.runtime.handle().clone()
    }

    fn apply_boot(&mut self, outcome: BootOutcome, cx: &mut Context<Self>) {
        match outcome.session {
            Err(e) => {
                self.state.fail(e.to_string());
                return;
            }
            Ok(session) => self.state.apply_session(session),
        }
        match outcome.configuration {
            Ok(configuration) => self.state.apply_configuration(configuration),
            Err(e) => self.state.record_error(e.to_string()),
        }
        match outcome.state {
            Ok(state) => {
                let was_ready = self.state.is_ready();
                self.state.apply_state(state);
                self.notify_new_assistant(was_ready, cx);
                self.update_keep_awake();
            }
            Err(e) => {
                if self.state.is_ready() {
                    self.state.record_error(e.to_string());
                } else {
                    self.state.fail(e.to_string());
                }
            }
        }
    }

    /// Spawns (or respawns) the bundled local server via the launch
    /// core and waits for health readiness, single-flight. Success
    /// deposits the process in the shared slot (replacing — and
    /// thereby stopping — any previous child), installs its client,
    /// and boots; failure lands in `ServerFailed` with the launch
    /// error's token-free reason (stderr tail included by the
    /// launch core on early exit), mirrored to stderr.
    fn launch_local(&mut self, cx: &mut Context<Self>) {
        if self.launching {
            return;
        }
        self.launching = true;
        self.state.begin_start();
        let handle = self.handle();
        let server_slot = Arc::clone(&self.server_slot);
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { handle.block_on(crate::launch::launch_local()) })
                .await;
            let _ = this.update(cx, |view, cx| {
                view.launching = false;
                match result {
                    Ok(launched) => {
                        if let Ok(mut slot) = view.pg_slot.lock() {
                            // Replacing the previous guard stops
                            // its Postgres (Drop backstop).
                            *slot = launched.pg;
                        }
                        if let Ok(mut slot) = server_slot.lock() {
                            *slot = Some(launched.process);
                        }
                        view.clear_presentation_image(cx);
                        view.client = Some(launched.client);
                        view.mode = ModeChoice::Local;
                        view._events_task = None;
                        view.setup.mark_ready();
                        view.state.begin_connect();
                        view.refresh_all(cx);
                        view.start_events_task(cx);
                    }
                    Err(e) => {
                        eprintln!("nod-desktop: local server failed to start: {e}");
                        if matches!(view.setup.step, crate::state::SetupStep::Preparing) {
                            view.setup.fail(e.to_string());
                        }
                        view.state
                            .fail_start(format!("Local server failed to start: {e}"));
                    }
                }
                cx.notify();
            });
        })
        .detach();
        cx.notify();
    }

    /// Sidebar Retry/Refresh dispatch: relaunch after a local
    /// launch failure; re-resolve env/file config when no client
    /// exists yet (the user may have fixed the file); otherwise a
    /// plain re-probe of the connected server.
    fn retry(&mut self, cx: &mut Context<Self>) {
        if self.state.server_failed_message().is_some() {
            self.launch_local(cx);
            return;
        }
        if self.client.is_none() {
            let seed = resolve_seed(None);
            self.mode = seed.mode.clone();
            self.prefs = seed.prefs.clone();
            if seed.state.is_starting_server() {
                self.state.begin_start();
                self.launch_local(cx);
                return;
            }
            match seed.client {
                Some(client) => {
                    self.clear_presentation_image(cx);
                    self.client = Some(client);
                    self._events_task = None;
                    self.state.begin_connect();
                    self.refresh_all(cx);
                    self.start_events_task(cx);
                }
                None => {
                    if let AppStatus::Error(message) = seed.state.status().clone() {
                        self.state.fail(message);
                    }
                }
            }
            cx.notify();
            return;
        }
        self.refresh_all(cx);
    }

    /// Full gate sequence: session, configuration, state.
    fn refresh_all(&mut self, cx: &mut Context<Self>) {
        if self.refreshing {
            return;
        }
        let Some(client) = self.client.clone() else {
            return;
        };
        self.refreshing = true;
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let outcome = cx
                .background_executor()
                .spawn(async move { handle.block_on(boot(&client)) })
                .await;
            let _ = this.update(cx, |view, cx| {
                view.apply_boot(outcome, cx);
                view.finish_refresh(cx);
            });
        })
        .detach();
    }

    fn sync_draft_from_input(&mut self, cx: &mut Context<Self>) {
        let content = self.input.read(cx).content_string();
        self.state.set_draft(content);
    }

    /// Sends the current draft (Enter key or Send button). On
    /// success the echo shows via `AppState` until the confirming
    /// state fetch lands; on failure the draft (and its stable
    /// idempotency key) stays in both the input and the state.
    fn send_draft(&mut self, cx: &mut Context<Self>) {
        if self.state.is_sending() {
            return;
        }
        self.sync_draft_from_input(cx);
        let Some(outgoing) = self.state.take_draft_for_send() else {
            return;
        };
        let Some(client) = self.client.clone() else {
            self.state
                .mark_send_failed(&outgoing, "Server client is unavailable.");
            cx.notify();
            return;
        };
        self.update_keep_awake();
        cx.notify();
        let handle = self.handle();
        let send_text = outgoing.text.clone();
        let client_message_id = outgoing.client_message_id;
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move {
                    handle.block_on(client.send_message(&send_text, client_message_id))
                })
                .await;
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok(outcome) => {
                        let Some(cleared) = view.state.mark_sent(&outgoing, outcome) else {
                            return;
                        };
                        view.update_keep_awake();
                        if cleared {
                            view.input.update(cx, |input, cx| input.clear(cx));
                        }
                        view.refresh_state(cx);
                    }
                    Err(e) => {
                        view.state.mark_send_failed(&outgoing, e.to_string());
                        view.update_keep_awake();
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn load_older(&mut self, cx: &mut Context<Self>) {
        if self.loading_older {
            return;
        }
        let (Some(thread_id), Some(cursor)) = (self.state.thread_id(), self.state.older_cursor())
        else {
            return;
        };
        let Some(client) = self.client.clone() else {
            return;
        };
        self.loading_older = true;
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let request_cursor = cursor.clone();
            let result = cx
                .background_executor()
                .spawn(async move { handle.block_on(client.fetch_older_messages(&request_cursor)) })
                .await;
            let _ = this.update(cx, |view, cx| {
                view.loading_older = false;
                // A refresh may switch threads or invalidate the page boundary.
                if view.state.thread_id() == Some(thread_id)
                    && view.state.older_cursor().as_deref() == Some(cursor.as_str())
                {
                    match result {
                        Ok(page) => view.state.apply_older_page(page),
                        Err(e) => view.state.record_error(e.to_string()),
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn stop(&mut self, cx: &mut Context<Self>) {
        let Some(client) = self.client.clone() else {
            return;
        };
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { handle.block_on(client.stop_generation()) })
                .await;
            let _ = this.update(cx, |view, cx| {
                if let Err(e) = result {
                    view.state.record_error(e.to_string());
                }
                view.refresh_state(cx);
                cx.notify();
            });
        })
        .detach();
    }

    /// Starts the SSE refetch task (D1b) against the current
    /// client, unless one is already running. The stream carries
    /// event names only: any non-empty chunk triggers a state
    /// refetch (single-flight via `refreshing`), stream end or
    /// error reconnects after the poll interval, and the 5s poll
    /// task stands as fallback throughout. Each chunk read is
    /// driven on the tokio runtime (`Handle::block_on`), moving
    /// the `Response` in and out of the background spawn.
    fn start_events_task(&mut self, cx: &mut Context<Self>) {
        if self._events_task.is_some() {
            return;
        }
        let Some(client) = self.client.clone() else {
            return;
        };
        let handle = self.handle();
        self._events_task = Some(cx.spawn(async move |this, cx| {
            let mut client = client;
            loop {
                let open_handle = handle.clone();
                let open_client = client.clone();
                let (returned_client, opened) = cx
                    .background_executor()
                    .spawn(async move {
                        let result = open_handle.block_on(open_client.open_events());
                        (open_client, result)
                    })
                    .await;
                client = returned_client;
                let mut response = match opened {
                    Ok(response) => response,
                    Err(_) => {
                        cx.background_executor().timer(POLL_INTERVAL).await;
                        continue;
                    }
                };
                loop {
                    let chunk_handle = handle.clone();
                    let (returned_response, chunk) = cx
                        .background_executor()
                        .spawn(async move {
                            chunk_handle.block_on(async move {
                                let result = response.chunk().await;
                                (response, result)
                            })
                        })
                        .await;
                    response = returned_response;
                    match chunk {
                        Ok(Some(bytes)) if !bytes.is_empty() => {
                            let updated = this.update(cx, |view, cx| view.refresh_state(cx));
                            if updated.is_err() {
                                return;
                            }
                        }
                        // Stream ended or errored: reconnect.
                        Ok(_) | Err(_) => break,
                    }
                }
                cx.background_executor().timer(POLL_INTERVAL).await;
            }
        }));
    }

    /// Answers a pending approval card (D1a): sends the chosen
    /// button label as the message text with the approval answer,
    /// then refetches state. Double-clicks are refused by the
    /// in-flight set in `AppState`. A 409 `approval_unavailable`
    /// (approval already settled elsewhere) is recorded as an
    /// error and still refetched, so the card settles to its
    /// server truth. The choice-card variant (skip/stop-task)
    /// needs server fields `ApprovalView` does not carry — named
    /// remainder, not invented here.
    fn answer_approval(
        &mut self,
        cx: &mut Context<Self>,
        message_id: uuid::Uuid,
        approval: ApprovalView,
        approved: bool,
    ) {
        if approved && workspace_approval_incomplete(&approval) {
            return;
        }
        if !self.state.begin_approval_answer(approval.id) {
            return;
        }
        let label = if approved {
            approval_approve_label(&approval.title)
        } else {
            approval_decline_label(&approval.title, approval.decline.as_deref())
        };
        let Some(client) = self.client.clone() else {
            self.state.finish_approval_answer(approval.id);
            return;
        };
        let answer = ApprovalAnswer {
            approval_id: approval.id,
            approved,
        };
        let approval_id = approval.id;
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move {
                    handle.block_on(client.send_approval_answer(message_id, &label, answer))
                })
                .await;
            let _ = this.update(cx, |view, cx| {
                view.state.finish_approval_answer(approval_id);
                if let Err(e) = result {
                    view.state.record_error(e.to_string());
                }
                view.refresh_state(cx);
                cx.notify();
            });
        })
        .detach();
        cx.notify();
    }

    /// Stops any spawned local server + embedded Postgres and
    /// clears both slots (mode switches away from local, D4).
    fn stop_local_processes(&self) {
        if let Ok(mut slot) = self.server_slot.lock()
            && let Some(mut process) = slot.take()
        {
            let _ = process.shutdown();
        }
        if let Ok(mut slot) = self.pg_slot.lock()
            && let Some(mut pg) = slot.take()
        {
            let _ = pg.shutdown();
        }
    }

    /// Applies a preferences mutation (D11): clamps zoom,
    /// persists the version-2 settings file (connection config
    /// preserved), and runs the platform side effects for
    /// changed toggles (login item D7, keep-awake D7). Persist
    /// or platform failures are recorded in the banner and the
    /// in-memory value stays — never a silent success.
    fn mutate_prefs(&mut self, cx: &mut Context<Self>, mutate: impl FnOnce(&mut DesktopPrefs)) {
        let old = self.prefs.clone();
        mutate(&mut self.prefs);
        self.prefs.zoom = clamped_zoom(self.prefs.zoom);
        let settings = DesktopSettings::new(
            SavedConfig::from_mode_choice(&self.mode),
            self.prefs.clone(),
        );
        if let Err(error) = save_desktop_settings(&self.config_path, &settings) {
            self.state.record_error(error.to_string());
        }
        if self.prefs.launch_at_login != old.launch_at_login
            && let Ok(exe) = std::env::current_exe()
            && let Err(error) = crate::platform::set_open_at_login(self.prefs.launch_at_login, &exe)
        {
            self.state.record_error(error);
        }
        self.update_keep_awake();
        cx.notify();
    }

    /// Keep-awake hold (D7): held only while the preference is
    /// on AND the engine reports working (a send in flight —
    /// the interim engine-working signal available in the view;
    /// upstream also gates on waiting-for-user and battery,
    /// named manual-smoke remainders).
    fn update_keep_awake(&mut self) {
        let want = self.prefs.keep_awake
            && (self.state.is_sending() || self.state.is_awaiting_send_confirmation());
        if let Err(error) = self.keep_awake.set_hold(want) {
            self.state.record_error(error);
        }
    }

    /// Current UTC "HH:MM" for the quiet-hours gate. Local-time
    /// conversion needs a platform call GPUI does not expose
    /// here; UTC is the documented interim (manual-smoke
    /// remainder in `main.rs`), and the comparison itself is
    /// the upstream-ported `state::is_quiet_time`.
    fn now_hhmm_utc() -> String {
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        format!("{:02}:{:02}", (secs / 3600) % 24, (secs / 60) % 60)
    }

    /// Fires a desktop notification for the newest unseen
    /// assistant message (D6), when prefs + quiet hours + the
    /// foreground-suppression proxy allow. History on first
    /// load only seeds the seen set. The notification itself
    /// runs on the background executor (D-Bus call can block).
    fn notify_new_assistant(&mut self, was_ready: bool, cx: &mut Context<Self>) {
        let mut newest: Option<crate::client::MessageView> = None;
        let mut current_ids: Vec<uuid::Uuid> = Vec::new();
        for message in self.state.messages() {
            if message.role == MessageRole::Assistant {
                current_ids.push(message.id);
                if !self.seen_assistant.contains(&message.id) {
                    newest = Some(message.clone());
                }
            }
        }
        if self.seen_assistant.len() > 1000 {
            self.seen_assistant.clear();
        }
        self.seen_assistant.extend(current_ids);
        if !was_ready || newest.is_none() {
            return;
        }
        let message = newest.unwrap();
        let names: Vec<String> = message
            .attachments
            .iter()
            .filter_map(|att| att.name.clone())
            .collect();
        if !should_notify(
            &self.prefs,
            &Self::now_hhmm_utc(),
            self.state.window_focused(),
        ) {
            return;
        }
        // No secret list is passed: the desktop credential is
        // never a message-content secret here, and inventing
        // one would weaken the port. Redaction still runs.
        let preview = notification_preview_for_message(&message.text, &names, &[]);
        cx.background_executor()
            .spawn(async move {
                if let Err(error) = crate::platform::show_notification("Nod", &preview) {
                    eprintln!("nod-desktop: {error}");
                }
            })
            .detach();
    }

    /// Poll-tick background work (D7 tray actions, D15 IPC):
    /// drained every poll interval alongside the state refetch.
    fn poll_background(&mut self, cx: &mut Context<Self>) {
        let action = self.tray.as_ref().and_then(|tray| tray.poll());
        if let Some(action) = action {
            self.handle_tray_action(action, cx);
        }
        if let Some(request) = crate::platform::take_instance_request(&self.instance_dir) {
            self.apply_instance_request(request);
            cx.notify();
        }
    }

    fn handle_tray_action(&mut self, action: crate::platform::TrayAction, cx: &mut Context<Self>) {
        use crate::platform::TrayAction;
        match action {
            TrayAction::Open => {
                self.show_settings = false;
                self.show_feedback = false;
            }
            TrayAction::Settings => self.show_settings = true,
            TrayAction::Feedback => self.show_feedback = true,
            TrayAction::CheckForUpdates => {
                // D8 is CLASSIFY-SEAM-EXTERNAL on D9 signed
                // releases (plan): report unavailable, honestly.
                self.state.record_error(
                    "Auto-update is unavailable until signed releases ship (desktop D8).",
                );
            }
            TrayAction::TurnOff => {
                self.stop_local_processes();
                self.state.record_error(
                    "Local server stopped from the tray. Use Retry server to start it again.",
                );
            }
        }
        cx.notify();
    }

    /// Applies one second-instance IPC request (D15): `--quit`
    /// stops the local processes; a `nod://open…` path opens
    /// settings or anchors the scroll/focus highlight.
    fn apply_instance_request(&mut self, request: serde_json::Value) {
        if request.get("quit").and_then(serde_json::Value::as_bool) == Some(true) {
            self.stop_local_processes();
            self.state
                .record_error("Quit requested by a second Nod instance; local server stopped.");
            return;
        }
        let Some(raw_path) = request.get("path").and_then(serde_json::Value::as_str) else {
            return;
        };
        let Some(path) = parse_app_open_path(raw_path, DEEPLINK_PAGES) else {
            return;
        };
        if path.starts_with("/settings") {
            self.show_settings = true;
        }
        if let Some(id) = path.strip_prefix("/prepared/")
            && let Ok(uuid) = id.parse()
        {
            self.state.request_scroll_to(uuid);
        }
    }

    // -- First-run setup actions (D5) --------------------------------

    fn setup_choose_local(&mut self, cx: &mut Context<Self>) {
        self.setup.choose_remote(false);
        cx.notify();
    }

    fn setup_choose_remote(&mut self, cx: &mut Context<Self>) {
        self.setup.choose_remote(true);
        cx.notify();
    }

    fn setup_pick_storage(&mut self, cx: &mut Context<Self>) {
        cx.spawn(async move |this, cx| {
            let picked = cx
                .background_executor()
                .spawn(async move { rfd::FileDialog::new().pick_folder() })
                .await;
            let _ = this.update(cx, |view, cx| {
                if let Some(dir) = picked {
                    view.setup.storage_dir = Some(dir.clone());
                    view.mutate_prefs(cx, |prefs| {
                        prefs.computer_directory = Some(dir);
                    });
                }
            });
        })
        .detach();
    }

    fn setup_continue(&mut self, cx: &mut Context<Self>) {
        if self.setup.remote {
            // Remote branch: the D4 SERVER section owns URL +
            // token entry, probing, and saving. Hand off there
            // instead of inventing a second credential flow.
            self.setup.mark_ready();
            self.show_settings = true;
            self.state.record_error(
                "Enter your remote server URL and token in SERVER, then Save remote server.",
            );
            cx.notify();
            return;
        }
        self.setup
            .confirm_storage(self.prefs.computer_directory.clone());
        if let Some(dir) = &self.setup.storage_dir {
            // launch.rs resolves the profile root from this env
            // on every launch; setting it here makes the setup
            // storage choice real for the local branch.
            // SAFETY: this runs on the GPUI main thread before any
            // concurrent env read that could race; the var is only
            // read by launch resolution on the same thread.
            unsafe { std::env::set_var(crate::launch::PROFILE_ROOT_ENV, dir) };
        }
        self.launch_local(cx);
    }

    // -- Attachment actions (D12) -------------------------------------

    /// Save-as: system dialog first, then download over the
    /// authenticated client path and write the chosen file.
    fn save_attachment(&mut self, att: AttachmentView, cx: &mut Context<Self>) {
        let Some(id) = att.id else {
            self.state.record_error("This file is unavailable.");
            cx.notify();
            return;
        };
        let Some(client) = self.client.clone() else {
            self.state.record_error("This file is unavailable.");
            cx.notify();
            return;
        };
        let default_name = safe_download_name(att.name.as_deref().unwrap_or("download"));
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let chosen = cx
                .background_executor()
                .spawn(async move {
                    rfd::FileDialog::new()
                        .set_file_name(&default_name)
                        .save_file()
                })
                .await;
            let Some(path) = chosen else {
                return;
            };
            let result = cx
                .background_executor()
                .spawn(async move {
                    match handle.block_on(client.download_artifact(id)) {
                        Ok(bytes) if (bytes.len() as u64) <= ARTIFACT_MAX_BYTES => {
                            std::fs::write(&path, &bytes).map_err(|e| e.to_string())
                        }
                        Ok(_) => Err("This file is too large.".to_string()),
                        Err(e) => Err(e.to_string()),
                    }
                })
                .await;
            let _ = this.update(cx, |view, cx| {
                if let Err(error) = result {
                    view.state.record_error(error);
                }
                cx.notify();
            });
        })
        .detach();
    }

    /// Stages an attachment into the temp staging cache and
    /// either opens it with the default application (Open) or
    /// copies its path to the clipboard (Copy).
    fn stage_attachment(&mut self, att: AttachmentView, copy_path: bool, cx: &mut Context<Self>) {
        let Some(id) = att.id else {
            self.state.record_error("This file is unavailable.");
            cx.notify();
            return;
        };
        let Some(client) = self.client.clone() else {
            self.state.record_error("This file is unavailable.");
            cx.notify();
            return;
        };
        let name = safe_download_name(att.name.as_deref().unwrap_or("download"));
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move {
                    let dir = std::env::temp_dir().join("nod-files").join(id.to_string());
                    let bytes = handle
                        .block_on(client.download_artifact(id))
                        .map_err(|e| e.to_string())?;
                    if (bytes.len() as u64) > ARTIFACT_MAX_BYTES {
                        return Err::<std::path::PathBuf, String>(
                            "This file is too large.".to_string(),
                        );
                    }
                    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
                    let path = dir.join(&name);
                    std::fs::write(&path, &bytes).map_err(|e| e.to_string())?;
                    Ok(path)
                })
                .await;
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok(path) => {
                        if let Some(evicted) = view.staging.insert(id, path.clone()) {
                            let _ = std::fs::remove_file(evicted);
                        }
                        if copy_path {
                            cx.write_to_clipboard(ClipboardItem::new_string(
                                path.display().to_string(),
                            ));
                        } else if let Err(error) = crate::platform::open_path(&path) {
                            view.state.record_error(error);
                        }
                    }
                    Err(error) => view.state.record_error(error),
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn clear_presentation_image(&mut self, cx: &mut Context<Self>) {
        self.presentation_image_task = None;
        if let Some((_, PresentationImage::Loaded(image))) = self.presentation_image.take() {
            image.remove_asset(cx);
        }
    }

    fn load_presentation_image(&mut self, id: uuid::Uuid, cx: &mut Context<Self>) {
        self.clear_presentation_image(cx);
        let Some(client) = self.client.clone() else {
            self.presentation_image = Some((
                id,
                PresentationImage::Failed("Server client is unavailable.".into()),
            ));
            cx.notify();
            return;
        };
        self.presentation_image = Some((id, PresentationImage::Loading));
        let handle = self.handle();
        self.presentation_image_task = Some(cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move {
                    let (mime, bytes) = handle
                        .block_on(client.download_artifact_preview(id))
                        .map_err(|e| e.to_string())?;
                    let format = gpui::ImageFormat::from_mime_type(&mime)
                        .ok_or_else(|| format!("Image previews for {mime} are unavailable."))?;
                    Ok(Arc::new(gpui::Image::from_bytes(format, bytes)))
                })
                .await;
            let _ = this.update(cx, |view, cx| {
                let image = match result {
                    Ok(image) => PresentationImage::Loaded(image),
                    Err(error) => PresentationImage::Failed(error),
                };
                view.presentation_image = Some((id, image));
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn render_presentation(
        &self,
        message_id: uuid::Uuid,
        value: &serde_json::Value,
        cx: &mut Context<Self>,
    ) -> gpui::Div {
        let content = presentation::content(value);
        let mut card = div()
            .mt_1()
            .px_3()
            .py_2()
            .flex()
            .flex_col()
            .gap_1()
            .rounded_md()
            .border_1()
            .border_color(rgb(BORDER))
            .text_sm()
            .text_color(rgb(TEXT_PRIMARY));
        if let Some(title) = value["title"].as_str().filter(|s| !s.trim().is_empty()) {
            card = card.child(
                div()
                    .font_weight(gpui::FontWeight::SEMIBOLD)
                    .child(title.to_string()),
            );
        }
        for line in content.lines {
            let row = div();
            #[cfg(test)]
            let row = row.debug_selector(|| format!("presentation:{line}"));
            card = card.child(row.child(line));
        }
        for (id, alt) in content.images {
            card = card.child(div().child(alt));
            let preview = self
                .presentation_image
                .as_ref()
                .filter(|(image_id, _)| *image_id == id);
            if let Some((_, PresentationImage::Loaded(image))) = preview {
                card = card.child(
                    gpui::img(Arc::clone(image))
                        .w_full()
                        .h(ui_rem(300.))
                        .with_fallback(|| {
                            div()
                                .child("This image could not be displayed.")
                                .into_any_element()
                        }),
                );
            } else if matches!(preview, Some((_, PresentationImage::Loading))) {
                card = card.child("Loading image…");
            } else {
                if let Some((_, PresentationImage::Failed(error))) = preview {
                    card = card.child(div().text_color(rgb(BG_DANGER)).child(error.clone()));
                }
                card = card.child(
                    div()
                        .id(SharedString::from(format!("preview-{message_id}-{id}")))
                        .cursor_pointer()
                        .text_color(rgb(BG_ACCENT))
                        .on_click(
                            cx.listener(move |this, _, _, cx| this.load_presentation_image(id, cx)),
                        )
                        .child("Show image"),
                );
            }
        }
        card
    }

    // -- Feedback dialog actions (D14) --------------------------------

    fn pick_feedback_attachment(&mut self, cx: &mut Context<Self>) {
        cx.spawn(async move |this, cx| {
            let picked = cx
                .background_executor()
                .spawn(async move {
                    rfd::FileDialog::new()
                        .add_filter(
                            "Images & documents",
                            &["png", "jpg", "jpeg", "webp", "pdf", "txt", "csv", "json"],
                        )
                        .pick_file()
                })
                .await;
            let Some(path) = picked else {
                return;
            };
            let result = cx
                .background_executor()
                .spawn(async move {
                    let name = path
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_default();
                    let mime = feedback_mime_for_name(&name)
                        .ok_or_else(|| "Choose a supported attachment up to 2 MB.".to_string())?;
                    let bytes = std::fs::read(&path).map_err(|e| e.to_string())?;
                    Ok::<(String, String, Vec<u8>), String>((name, mime.to_string(), bytes))
                })
                .await;
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok((name, mime, bytes)) => {
                        if let Err(error) = view.feedback_draft.attach(&name, &mime, bytes) {
                            view.state.record_error(error);
                        } else {
                            view.feedback_attachment_name = Some(name);
                        }
                    }
                    Err(error) => view.state.record_error(error),
                }
                cx.notify();
            });
        })
        .detach();
    }

    fn feedback_enabled(&self) -> bool {
        self.state
            .session()
            .is_some_and(|session| session.capabilities.feedback)
    }

    fn send_feedback(&mut self, cx: &mut Context<Self>) {
        if !self.feedback_enabled() {
            let msg = "Feedback delivery is disabled in this build.";
            self.feedback_draft.mark_failed(msg);
            self.state.record_error(msg);
            cx.notify();
            return;
        }
        let text = self.feedback_input.read(cx).content_string();
        self.feedback_draft.set_text(text);
        if !self.feedback_draft.can_send() {
            self.state
                .record_error("Describe the problem or suggestion first.");
            cx.notify();
            return;
        }
        let body = match self.feedback_draft.build_submission(
            env!("CARGO_PKG_VERSION"),
            Some(std::env::consts::OS),
            false,
        ) {
            Ok(body) => body,
            Err(error) => {
                self.state.record_error(error);
                cx.notify();
                return;
            }
        };
        let submission_id = body
            .get("submissionId")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_string();
        let Some(client) = self.client.clone() else {
            self.feedback_draft
                .mark_failed("This file is unavailable.".to_string());
            cx.notify();
            return;
        };
        self.feedback_draft.mark_sending();
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move {
                    let receipt = handle.block_on(client.submit_feedback(body))?;
                    let status = handle.block_on(client.fetch_feedback_status(&submission_id));
                    Ok::<_, ClientError>((receipt, status))
                })
                .await;
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok((receipt, status)) => {
                        let receipt_status = receipt
                            .get("status")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("sent");
                        let status_text = match status {
                            Ok(value) => value
                                .get("status")
                                .and_then(serde_json::Value::as_str)
                                .unwrap_or(receipt_status)
                                .to_string(),
                            Err(_) => receipt_status.to_string(),
                        };
                        view.feedback_draft
                            .mark_sent(format!("Sent ({status_text})"));
                    }
                    Err(error) => {
                        view.feedback_draft.mark_failed(error.to_string());
                        view.state.record_error(error.to_string());
                    }
                }
                cx.notify();
            });
        })
        .detach();
        cx.notify();
    }

    /// Sidebar "Save remote server" (D4): validates the URL +
    /// token fields, probes `GET /api/session` with the new
    /// credential, and only then persists the saved config
    /// (0600 file via `save_saved_config`) and applies it without
    /// relaunch — local processes stop, the client and mode
    /// switch, and state reboots. Validation/probe/persist
    /// failures surface in the banner and change nothing. Errors
    /// never echo the token (`RemoteConnection` redaction).
    /// Remainder vs upstream: the token stays in the 0600 config
    /// file; OS-keystore sealing (`keyring`) is a labelled
    /// follow-up, not smuggled into this slice.
    fn save_remote_connection(&mut self, cx: &mut Context<Self>) {
        let url = self.remote_url_input.read(cx).content_string();
        let token = self.remote_token_input.read(cx).content_string();
        let connection = match RemoteConnection::new(&url, &token) {
            Ok(connection) => connection,
            Err(e) => {
                self.state.record_error(e.to_string());
                cx.notify();
                return;
            }
        };
        let client = match NodClient::new(
            connection.url(),
            Auth::Bearer(connection.token().to_string()),
        ) {
            Ok(client) => client,
            Err(e) => {
                self.state.record_error(e.to_string());
                cx.notify();
                return;
            }
        };
        let saved = SavedConfig::from_mode_choice(&ModeChoice::Remote(connection.clone()));
        let prefs_snapshot = self.prefs.clone();
        let config_path = self.config_path.clone();
        let handle = self.handle();
        let probe_client = client.clone();
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { handle.block_on(probe_client.fetch_session()) })
                .await;
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok(session) => match save_desktop_settings(
                        &config_path,
                        &DesktopSettings::new(saved, prefs_snapshot),
                    ) {
                        Ok(()) => {
                            view.stop_local_processes();
                            view.clear_presentation_image(cx);
                            view.client = Some(client);
                            view.mode = ModeChoice::Remote(connection);
                            view._events_task = None;
                            view.state.apply_session(session);
                            view.state.begin_connect();
                            view.remote_token_input
                                .update(cx, |input, cx| input.clear(cx));
                            view.refresh_all(cx);
                            view.start_events_task(cx);
                        }
                        Err(e) => view.state.record_error(e.to_string()),
                    },
                    Err(e) => view.state.record_error(e.to_string()),
                }
                cx.notify();
            });
        })
        .detach();
    }

    /// Sidebar "Use local server" (D4): persists the local
    /// saved config, stops any remote-era state, and relaunches
    /// the bundled local server through the normal launch path.
    fn use_local_mode(&mut self, cx: &mut Context<Self>) {
        let settings = DesktopSettings::new(SavedConfig::Local, self.prefs.clone());
        if let Err(e) = save_desktop_settings(&self.config_path, &settings) {
            self.state.record_error(e.to_string());
            cx.notify();
            return;
        }
        self.stop_local_processes();
        self.clear_presentation_image(cx);
        self.client = None;
        self.mode = ModeChoice::Local;
        self._events_task = None;
        self.launch_local(cx);
    }

    fn status_text(&self) -> String {
        match self.state.status() {
            AppStatus::Connecting => "Connecting…".to_string(),
            AppStatus::StartingServer => "Starting server…".to_string(),
            AppStatus::ServerFailed(_) => "Server failed to start".to_string(),
            AppStatus::Ready => {
                if self.state.is_sending() {
                    "Sending…".to_string()
                } else {
                    "Connected".to_string()
                }
            }
            AppStatus::Error(_) => "Connection error".to_string(),
        }
    }

    fn banner_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if let AppStatus::Error(message) = self.state.status() {
            lines.push(message.clone());
        }
        if let Some(message) = self.state.server_failed_message() {
            lines.push(message.to_string());
        }
        if self.state.is_starting_server() {
            lines.push("Starting the local Nod server…".to_string());
        }
        if self.state.needs_onboarding() {
            lines.push("Finish Nod setup in your browser, then reopen this window.".to_string());
        }
        if self.state.llm_ready() == Some(false) {
            lines.push(
                "No model is configured on the server yet — replies will explain how to set one up."
                    .to_string(),
            );
        }
        if let Some(error) = self.state.last_error() {
            lines.push(error.to_string());
        }
        lines
    }

    /// Poll, SSE refresh, and post-send confirmation use the same live snapshot paths.
    fn refresh_state(&mut self, cx: &mut Context<Self>) {
        if self.refreshing {
            self.refresh_requested = true;
            return;
        }
        let Some(client) = self.client.clone() else {
            return;
        };
        self.refreshing = true;
        let request = self
            .handle()
            .spawn(async move { tokio::join!(client.fetch_state(), client.fetch_configuration()) });
        cx.spawn(async move |this, cx| {
            let result = request.await;
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok((state, configuration)) => {
                        let configuration_error = match configuration {
                            Ok(configuration) => {
                                view.state.apply_configuration(configuration);
                                None
                            }
                            Err(e) => Some(format!("Could not refresh server configuration: {e}")),
                        };
                        match state {
                            Ok(state) => {
                                let was_ready = view.state.is_ready();
                                view.state.apply_state(state);
                                view.notify_new_assistant(was_ready, cx);
                                if let Some(error) = configuration_error {
                                    view.state.record_error(error);
                                }
                            }
                            Err(e) => {
                                let error = configuration_error.map_or_else(
                                    || e.to_string(),
                                    |config| format!("{e} {config}"),
                                );
                                view.report_refresh_error(error);
                            }
                        }
                    }
                    Err(e) => view.report_refresh_error(format!("Could not refresh server: {e}")),
                }
                view.finish_refresh(cx);
            });
        })
        .detach();
    }

    fn report_refresh_error(&mut self, message: String) {
        if self.state.is_ready() {
            self.state.record_error(message);
        } else {
            self.state.fail(message);
        }
    }

    fn finish_refresh(&mut self, cx: &mut Context<Self>) {
        self.refreshing = false;
        self.update_keep_awake();
        if std::mem::take(&mut self.refresh_requested) {
            self.refresh_state(cx);
        }
        cx.notify();
    }

    fn toggle_notifications(&mut self, cx: &mut Context<Self>) {
        self.mutate_prefs(cx, |prefs| prefs.notifications = !prefs.notifications);
    }

    fn toggle_quiet_hours(&mut self, cx: &mut Context<Self>) {
        self.mutate_prefs(cx, |prefs| {
            prefs.quiet_hours_enabled = !prefs.quiet_hours_enabled;
        });
    }

    fn toggle_launch_at_login(&mut self, cx: &mut Context<Self>) {
        self.mutate_prefs(cx, |prefs| prefs.launch_at_login = !prefs.launch_at_login);
    }

    fn toggle_keep_awake(&mut self, cx: &mut Context<Self>) {
        self.mutate_prefs(cx, |prefs| prefs.keep_awake = !prefs.keep_awake);
    }

    fn toggle_settings(&mut self, cx: &mut Context<Self>) {
        self.show_settings = !self.show_settings;
        cx.notify();
    }

    fn toggle_feedback(&mut self, cx: &mut Context<Self>) {
        self.show_feedback = !self.show_feedback;
        cx.notify();
    }

    fn pref_row(
        &self,
        cx: &mut Context<Self>,
        id: &'static str,
        label: &str,
        value: String,
        action: fn(&mut Self, &mut Context<Self>),
    ) -> impl IntoElement {
        div()
            .id(id)
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap_2()
            .child(
                div()
                    .text_sm()
                    .text_color(rgb(TEXT_PRIMARY))
                    .child(label.to_string()),
            )
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap_2()
                    .child(div().text_sm().text_color(rgb(TEXT_MUTED)).child(value))
                    .child(
                        div()
                            .id(format!("{id}-toggle"))
                            .px_2()
                            .py_1()
                            .rounded_md()
                            .bg(rgb(BG_USER_MSG))
                            .text_color(rgb(TEXT_PRIMARY))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(BORDER)))
                            .on_click(cx.listener(move |this, _, _, cx| action(this, cx)))
                            .child("Toggle"),
                    ),
            )
    }

    /// Sidebar SETTINGS section (D11): persisted preferences
    /// with the platform toggles (D6 quiet hours, D7 login item
    /// + keep-awake), feedback entry (D14), and the honest
    ///   update check (D8 seam). Theme/zoom/computer-directory
    ///   are stored values shown read-only here; the stored zoom
    ///   multiplies the automatic display scale in `render`.
    fn render_settings_section(&mut self, cx: &mut Context<Self>) -> impl IntoElement {
        let on_off = |value: bool| if value { "On" } else { "Off" }.to_string();
        let mut section = div()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .text_sm()
                    .text_color(rgb(TEXT_MUTED))
                    .child("SETTINGS"),
            )
            .child(
                div()
                    .id("settings-toggle")
                    .px_3()
                    .py_2()
                    .rounded_md()
                    .bg(rgb(BG_USER_MSG))
                    .text_color(rgb(TEXT_PRIMARY))
                    .cursor_pointer()
                    .hover(|s| s.bg(rgb(BORDER)))
                    .on_click(cx.listener(|this, _, _, cx| this.toggle_settings(cx)))
                    .child(if self.show_settings {
                        "Hide settings"
                    } else {
                        "Show settings"
                    }),
            );
        if self.show_settings {
            let computer_dir = self
                .prefs
                .computer_directory
                .as_ref()
                .map(|path| path.display().to_string())
                .unwrap_or_else(|| "default".to_string());
            section = section
                .child(self.pref_row(
                    cx,
                    "pref-notifications",
                    "Notifications",
                    on_off(self.prefs.notifications),
                    Self::toggle_notifications,
                ))
                .child(self.pref_row(
                    cx,
                    "pref-quiet-hours",
                    "Quiet hours",
                    format!(
                        "{} ({}–{})",
                        on_off(self.prefs.quiet_hours_enabled),
                        self.prefs.quiet_start,
                        self.prefs.quiet_end
                    ),
                    Self::toggle_quiet_hours,
                ))
                .child(self.pref_row(
                    cx,
                    "pref-launch-at-login",
                    "Launch at login",
                    on_off(self.prefs.launch_at_login),
                    Self::toggle_launch_at_login,
                ))
                .child(self.pref_row(
                    cx,
                    "pref-keep-awake",
                    "Keep awake while working",
                    on_off(self.prefs.keep_awake),
                    Self::toggle_keep_awake,
                ))
                .child(div().text_sm().text_color(rgb(TEXT_MUTED)).child(format!(
                    "Theme: {} · Zoom: {:.0}% · Data folder: {}",
                    self.prefs.theme,
                    clamped_zoom(self.prefs.zoom) * 100.0,
                    computer_dir
                )))
                .child(
                    div()
                        .id("feedback-toggle")
                        .px_3()
                        .py_2()
                        .rounded_md()
                        .bg(rgb(BG_USER_MSG))
                        .text_color(rgb(TEXT_PRIMARY))
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(BORDER)))
                        .on_click(cx.listener(|this, _, _, cx| this.toggle_feedback(cx)))
                        .child("Report a bug / feedback"),
                )
                .child(
                    div()
                        .id("updates-button")
                        .px_3()
                        .py_2()
                        .rounded_md()
                        .bg(rgb(BG_USER_MSG))
                        .text_color(rgb(TEXT_MUTED))
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(BORDER)))
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.handle_tray_action(
                                crate::platform::TrayAction::CheckForUpdates,
                                cx,
                            )
                        }))
                        .child("Check for updates"),
                );
        }
        section
    }

    /// Feedback dialog panel (D14): category, text, optional
    /// picked-image attachment (auto-capture is SEAM-EXTERNAL),
    /// review-before-send phase line, and Send. Nothing is
    /// submitted until Send is clicked.
    fn render_feedback_panel(&mut self, cx: &mut Context<Self>) -> gpui::Div {
        let phase_line = match &self.feedback_draft.phase {
            crate::state::FeedbackPhase::Idle => String::new(),
            crate::state::FeedbackPhase::Ready => {
                "Ready for review — nothing has been sent yet.".to_string()
            }
            crate::state::FeedbackPhase::Sending => "Sending…".to_string(),
            crate::state::FeedbackPhase::Sent(summary) => summary.clone(),
            crate::state::FeedbackPhase::Failed(error) => format!("Not sent: {error}"),
        };
        let attachment_label = self
            .feedback_attachment_name
            .clone()
            .unwrap_or_else(|| "No attachment".to_string());
        let category_button = |cx: &mut Context<Self>,
                               id: &'static str,
                               label: &'static str,
                               category: &'static str,
                               selected: bool| {
            div()
                .id(id)
                .px_3()
                .py_1()
                .rounded_md()
                .bg(rgb(if selected { BG_ACCENT } else { BG_USER_MSG }))
                .text_color(rgb(if selected {
                    TEXT_ON_ACCENT
                } else {
                    TEXT_PRIMARY
                }))
                .cursor_pointer()
                .hover(|s| s.bg(rgb(BORDER)))
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.feedback_draft.set_category(category);
                    cx.notify();
                }))
                .child(label)
        };
        div()
            .flex()
            .flex_col()
            .gap_2()
            .p_3()
            .bg(rgb(BG_PANEL))
            .border_t_1()
            .border_color(rgb(BORDER))
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .justify_between()
                    .child(
                        div()
                            .text_color(rgb(TEXT_PRIMARY))
                            .child("Bug report / feedback"),
                    )
                    .child(
                        div()
                            .id("feedback-close")
                            .px_2()
                            .py_1()
                            .rounded_md()
                            .text_color(rgb(TEXT_MUTED))
                            .cursor_pointer()
                            .hover(|s| s.text_color(rgb(TEXT_PRIMARY)))
                            .on_click(cx.listener(|this, _, _, cx| this.toggle_feedback(cx)))
                            .child("Close"),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_row()
                    .gap_2()
                    .child(category_button(
                        cx,
                        "feedback-category-bug",
                        "Bug",
                        "bug",
                        self.feedback_draft.category == "bug",
                    ))
                    .child(category_button(
                        cx,
                        "feedback-category-feature",
                        "Feature",
                        "feature",
                        self.feedback_draft.category == "feature",
                    ))
                    .child(category_button(
                        cx,
                        "feedback-category-other",
                        "Other",
                        "other",
                        self.feedback_draft.category == "other",
                    )),
            )
            .child(self.feedback_input.clone())
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .text_sm()
                            .text_color(rgb(TEXT_MUTED))
                            .child(attachment_label),
                    )
                    .child(
                        div()
                            .id("feedback-attach")
                            .px_3()
                            .py_1()
                            .rounded_md()
                            .bg(rgb(BG_USER_MSG))
                            .text_color(rgb(TEXT_PRIMARY))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(BORDER)))
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.pick_feedback_attachment(cx)
                            }))
                            .child("Attach image…"),
                    ),
            )
            .child(
                div()
                    .text_sm()
                    .text_color(rgb(TEXT_MUTED))
                    .child("Automatic screenshot capture is not available in this build — attach an image instead."),
            )
            .child(div().text_sm().text_color(rgb(TEXT_PRIMARY)).child(phase_line))
            .when(!self.feedback_enabled(), |el| {
                el.child(
                    div()
                        .text_sm()
                        .text_color(rgb(TEXT_MUTED))
                        .child("Feedback delivery is disabled in this build."),
                )
            })
            .child({
                let enabled = self.feedback_enabled();
                div()
                    .id("feedback-send")
                    .px_4()
                    .py_2()
                    .rounded_md()
                    .bg(rgb(if enabled { BG_ACCENT } else { BG_USER_MSG }))
                    .text_color(rgb(if enabled { TEXT_ON_ACCENT } else { TEXT_MUTED }))
                    .when(enabled, |el| {
                        el.cursor_pointer()
                            .hover(|s| s.bg(rgb(0xb4befe)))
                            .on_click(cx.listener(|this, _, _, cx| this.send_feedback(cx)))
                    })
                    .child("Review & send")
            })
    }

    /// GPUI SetupView panel (D5): mode + storage choices over
    /// the launch lifecycle. Remote continues into the D4
    /// SERVER section; local launches the bundled server.
    fn render_setup_panel(&mut self, cx: &mut Context<Self>) -> impl IntoElement {
        let storage_label = self
            .setup
            .storage_dir
            .clone()
            .or_else(|| self.prefs.computer_directory.clone())
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "default profile directory".to_string());
        let step_text = match &self.setup.step {
            crate::state::SetupStep::ChooseMode => {
                "Choose how to run Nod. You can change this later in SERVER.".to_string()
            }
            crate::state::SetupStep::ChooseStorage => {
                if self.setup.remote {
                    "Enter your server in the SERVER section, then continue.".to_string()
                } else {
                    format!("Local data folder: {storage_label}")
                }
            }
            crate::state::SetupStep::Preparing => "Preparing Nod…".to_string(),
            crate::state::SetupStep::Failed(message) => message.clone(),
            crate::state::SetupStep::Done => String::new(),
        };
        let mut panel = div()
            .id("setup-panel")
            .flex_1()
            .min_h_0()
            .overflow_y_scroll()
            .flex()
            .flex_col()
            .items_center()
            .justify_center()
            .gap_3()
            .p_6()
            .child(
                div()
                    .text_xl()
                    .text_color(rgb(TEXT_PRIMARY))
                    .child("Set up Nod"),
            )
            .child(div().text_color(rgb(TEXT_MUTED)).child(step_text));
        match &self.setup.step {
            crate::state::SetupStep::ChooseMode => {
                panel = panel
                    .child(
                        div()
                            .id("setup-local")
                            .px_4()
                            .py_2()
                            .rounded_md()
                            .bg(rgb(BG_ACCENT))
                            .text_color(rgb(TEXT_ON_ACCENT))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(0xb4befe)))
                            .on_click(cx.listener(|this, _, _, cx| this.setup_choose_local(cx)))
                            .child("Run the bundled server on this computer"),
                    )
                    .child(
                        div()
                            .id("setup-remote")
                            .px_4()
                            .py_2()
                            .rounded_md()
                            .bg(rgb(BG_USER_MSG))
                            .text_color(rgb(TEXT_PRIMARY))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(BORDER)))
                            .on_click(cx.listener(|this, _, _, cx| this.setup_choose_remote(cx)))
                            .child("Connect to a remote Nod server"),
                    );
            }
            crate::state::SetupStep::ChooseStorage => {
                if !self.setup.remote {
                    panel = panel.child(
                        div()
                            .id("setup-storage")
                            .px_4()
                            .py_2()
                            .rounded_md()
                            .bg(rgb(BG_USER_MSG))
                            .text_color(rgb(TEXT_PRIMARY))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(BORDER)))
                            .on_click(cx.listener(|this, _, _, cx| this.setup_pick_storage(cx)))
                            .child("Choose storage folder…"),
                    );
                }
                panel = panel
                    .child(
                        div()
                            .id("setup-continue")
                            .px_4()
                            .py_2()
                            .rounded_md()
                            .bg(rgb(BG_ACCENT))
                            .text_color(rgb(TEXT_ON_ACCENT))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(0xb4befe)))
                            .on_click(cx.listener(|this, _, _, cx| this.setup_continue(cx)))
                            .child("Continue"),
                    )
                    .child(
                        div()
                            .id("setup-back")
                            .px_3()
                            .py_1()
                            .rounded_md()
                            .text_color(rgb(TEXT_MUTED))
                            .cursor_pointer()
                            .hover(|s| s.text_color(rgb(TEXT_PRIMARY)))
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.setup = SetupState::new();
                                cx.notify();
                            }))
                            .child("Back"),
                    );
            }
            crate::state::SetupStep::Failed(_) => {
                panel = panel.child(
                    div()
                        .id("setup-retry")
                        .px_4()
                        .py_2()
                        .rounded_md()
                        .bg(rgb(BG_ACCENT))
                        .text_color(rgb(TEXT_ON_ACCENT))
                        .cursor_pointer()
                        .hover(|s| s.bg(rgb(0xb4befe)))
                        .on_click(cx.listener(|this, _, _, cx| this.setup_continue(cx)))
                        .child("Retry"),
                );
            }
            _ => {}
        }
        panel.child(
            div()
                .text_sm()
                .text_color(rgb(TEXT_MUTED))
                .child(GUEST_RUNTIME_UNAVAILABLE),
        )
    }
}

impl Render for ChatView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        // Auto UI scale: re-derived every frame from the display the
        // window is on (it may move between monitors) times the
        // stored zoom; every rem-based size follows the rem.
        let scale = match window.display(cx) {
            Some(display) => {
                let screen = display.bounds().size;
                crate::state::effective_ui_scale(
                    f32::from(screen.width),
                    f32::from(screen.height),
                    self.prefs.zoom,
                )
            }
            None => clamped_zoom(self.prefs.zoom),
        };
        window.set_rem_size(px(crate::state::UI_BASE_REM_PX * scale));
        // Foreground-suppression proxy for D6 (see AppState
        // window_focused docs) and the D15 scroll anchor: both
        // are consumed once per render without notifying.
        let focused = self.input.read(cx).focus_handle.is_focused(window);
        self.state.set_window_focused(focused);
        let scroll_target = self.state.take_scroll_target();
        let visible = self.state.visible_messages();
        let status_color = match self.state.status() {
            AppStatus::Error(_) | AppStatus::ServerFailed(_) => rgb(0xf38ba8),
            AppStatus::Ready => rgb(0xa6e3a1),
            AppStatus::StartingServer => rgb(0xf9e2af),
            AppStatus::Connecting => rgb(TEXT_MUTED),
        };

        let banner = match self.banner_lines().join("\n").trim().to_string() {
            banner if banner.is_empty() => div(),
            banner => div()
                .w_full()
                .px_4()
                .py_2()
                .bg(rgb(BG_DANGER))
                .text_color(rgb(0xffffff))
                .text_sm()
                .child(banner),
        };

        let stop_button = if self.state.is_sending() || self.state.is_awaiting_send_confirmation() {
            div()
                .id("stop-button")
                .px_3()
                .py_1()
                .rounded_md()
                .bg(rgb(BG_DANGER))
                .text_color(rgb(0xffffff))
                .cursor_pointer()
                .hover(|s| s.bg(rgb(0xa84444)))
                .on_click(cx.listener(|this, _, _, cx| this.stop(cx)))
                .child("Stop")
        } else {
            div().id("stop-button")
        };

        let decorations = window.window_decorations();
        let client_frame = matches!(decorations, Decorations::Client { .. });
        let window_controls = if client_frame {
            Some(window_control_buttons(window))
        } else {
            None
        };
        let titlebar = div()
            .id("titlebar")
            .h(ui_rem(48.))
            .w_full()
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .px_4()
            .bg(rgb(BG_PANEL))
            .border_b_1()
            .border_color(rgb(BORDER))
            .child(div().text_xl().text_color(rgb(TEXT_PRIMARY)).child("nod"))
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .text_sm()
                            .text_color(status_color)
                            .child(self.status_text()),
                    )
                    .child(stop_button)
                    .children(window_controls)
                    // Buttons here keep their clicks: no window drag.
                    .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation()),
            )
            .when(client_frame, |bar| {
                bar.on_mouse_down(MouseButton::Left, |event, window, _| {
                    if event.click_count >= 2 {
                        window.zoom_window();
                    } else {
                        window.start_window_move();
                    }
                })
                .on_mouse_down(MouseButton::Right, |event, window, _| {
                    window.show_window_menu(event.position);
                })
            });

        let thread_label = match self.state.thread_id() {
            Some(id) => format!("Conversation {}", short_id(&id.to_string())),
            None => "No conversation yet".to_string(),
        };
        // While the local server starts, the sidebar button is inert;
        // after a launch/config failure it retries the launch;
        // otherwise it refreshes the connected server.
        let needs_retry = self.state.server_failed_message().is_some()
            || (self.client.is_none() && matches!(self.state.status(), AppStatus::Error(_)));
        let sidebar_button = if self.state.is_starting_server() {
            div()
                .id("refresh-button")
                .px_3()
                .py_2()
                .rounded_md()
                .bg(rgb(BG_USER_MSG))
                .text_color(rgb(TEXT_MUTED))
                .child("Starting…")
        } else if needs_retry {
            div()
                .id("retry-button")
                .px_3()
                .py_2()
                .rounded_md()
                .bg(rgb(BG_USER_MSG))
                .text_color(rgb(TEXT_PRIMARY))
                .cursor_pointer()
                .hover(|s| s.bg(rgb(BORDER)))
                .on_click(cx.listener(|this, _, _, cx| this.retry(cx)))
                .child("Retry server")
        } else {
            div()
                .id("refresh-button")
                .px_3()
                .py_2()
                .rounded_md()
                .bg(rgb(BG_USER_MSG))
                .text_color(rgb(TEXT_PRIMARY))
                .cursor_pointer()
                .hover(|s| s.bg(rgb(BORDER)))
                .on_click(cx.listener(|this, _, _, cx| this.refresh_all(cx)))
                .child("Refresh")
        };
        // The sidebar scrolls on its own when it is taller than the
        // window, instead of stretching the body past the bottom edge.
        let sidebar = div()
            .id("sidebar")
            .w(ui_rem(232.))
            .flex_shrink_0()
            .min_h_0()
            .overflow_y_scroll()
            .flex()
            .flex_col()
            .gap_3()
            .p_4()
            .bg(rgb(BG_PANEL))
            .border_r_1()
            .border_color(rgb(BORDER))
            .child(div().text_sm().text_color(rgb(TEXT_MUTED)).child("THREAD"))
            .child(
                div()
                    .rounded_md()
                    .bg(rgb(BG_USER_MSG))
                    .px_3()
                    .py_2()
                    .child(div().text_color(rgb(TEXT_PRIMARY)).child(thread_label)),
            )
            .child(
                div()
                    .text_sm()
                    .text_color(rgb(TEXT_MUTED))
                    .child(format!("{} messages", visible.len())),
            )
            .child(sidebar_button)
            // Remote-server settings (D4): URL + token fields,
            // persisted after a session probe (see
            // `save_remote_connection`). Mode line names the
            // currently applied mode; edits apply only on Save.
            .child(div().text_sm().text_color(rgb(TEXT_MUTED)).child("SERVER"))
            .child(
                div()
                    .text_sm()
                    .text_color(rgb(TEXT_MUTED))
                    .child(match &self.mode {
                        ModeChoice::Local => "Mode: local (bundled server)".to_string(),
                        ModeChoice::Remote(connection) => {
                            format!("Mode: remote ({})", connection.url())
                        }
                    }),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_2()
                    .child(self.remote_url_input.clone())
                    .child(self.remote_token_input.clone())
                    .child(
                        div()
                            .id("save-remote-button")
                            .px_3()
                            .py_2()
                            .rounded_md()
                            .bg(rgb(BG_USER_MSG))
                            .text_color(rgb(TEXT_PRIMARY))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(BORDER)))
                            .on_click(cx.listener(|this, _, _, cx| this.save_remote_connection(cx)))
                            .child("Save remote server"),
                    )
                    .child(
                        div()
                            .id("use-local-button")
                            .px_3()
                            .py_2()
                            .rounded_md()
                            .bg(rgb(BG_USER_MSG))
                            .text_color(rgb(TEXT_PRIMARY))
                            .cursor_pointer()
                            .hover(|s| s.bg(rgb(BORDER)))
                            .on_click(cx.listener(|this, _, _, cx| this.use_local_mode(cx)))
                            .child("Use local server"),
                    ),
            )
            .child(self.render_settings_section(cx))
            .child(div().flex_1())
            .child(
                div()
                    .text_sm()
                    .text_color(rgb(TEXT_MUTED))
                    .child("One active conversation per account. Enter sends."),
            );

        let load_older_row = if self.loading_older {
            div().w_full().flex().justify_center().child(
                div()
                    .text_sm()
                    .text_color(rgb(TEXT_MUTED))
                    .child("Loading earlier messages…"),
            )
        } else if self.state.has_more_older() {
            div().w_full().flex().justify_center().child(
                div()
                    .id("load-older-button")
                    .px_3()
                    .py_2()
                    .rounded_md()
                    .bg(rgb(BG_USER_MSG))
                    .text_color(rgb(TEXT_PRIMARY))
                    .cursor_pointer()
                    .hover(|s| s.bg(rgb(BORDER)))
                    .on_click(cx.listener(|this, _, _, cx| this.load_older(cx)))
                    .child("Load earlier messages"),
            )
        } else {
            div()
        };

        let empty_state = if visible.is_empty() && self.state.is_ready() {
            div().w_full().flex().justify_center().child(
                div()
                    .text_color(rgb(TEXT_MUTED))
                    .child("No messages yet — say hello."),
            )
        } else {
            div()
        };

        let messages = div()
            .id("messages")
            .flex_1()
            .min_h_0()
            .overflow_scroll()
            .flex()
            .flex_col()
            .gap_3()
            .p_4()
            .child(load_older_row)
            .child(empty_state)
            .children(visible.iter().map(|msg| {
                let is_user = msg.role == MessageRole::User;
                let header = if msg.created_at.is_empty() {
                    format!("{} · sending…", role_label(msg.role))
                } else {
                    format!("{} · {}", role_label(msg.role), msg.created_at)
                };
                let approval_div = match &msg.approval {
                    Some(approval) => {
                        let mut card = div()
                            .mt_2()
                            .flex()
                            .flex_col()
                            .gap_1()
                            .border_1()
                            .border_color(rgb(BORDER))
                            .rounded_md()
                            .p_3()
                            .child(format!(
                                "Approval ({}) — {}",
                                approval_state_label(approval.state),
                                approval.title
                            ));
                        if let Some(body) = &approval.body {
                            card = card.child(div().w_full().min_w_0().whitespace_normal().child(body.clone()));
                        }
                        if let Some(fields) = &approval.fields {
                            card = card.child(div().flex().flex_col().gap_1().children(
                                fields.iter().map(|f| {
                                    div()
                                        .text_sm()
                                        .text_color(rgb(TEXT_MUTED))
                                        .child(format!("{}: {}", f.label, f.value))
                                }),
                            ));
                        }
                        let incomplete = workspace_approval_incomplete(approval);
                        if approval.body_cut == Some(true) {
                            let message = if incomplete {
                                "The server supplied only part of this command. Request it again after updating the server."
                            } else {
                                "Body preview was shortened."
                            };
                            card = card.child(div().text_sm().text_color(rgb(TEXT_MUTED)).child(message));
                        }
                        if approval.state.is_pending() {
                            if self.state.is_approval_in_flight(approval.id) {
                                card = card.child(
                                    div()
                                        .text_sm()
                                        .text_color(rgb(TEXT_MUTED))
                                        .child("Sending answer…"),
                                );
                            } else {
                                // D1a buttons, upstream ApprovalCard
                                // shape: decline ghost left, approve
                                // accent (destructive for
                                // delete/remove/trash verbs) right.
                                // Labels come from the pure state
                                // helpers tested against upstream.
                                let approve_label = approval_approve_label(&approval.title);
                                let decline_label = approval_decline_label(
                                    &approval.title,
                                    approval.decline.as_deref(),
                                );
                                let destructive = approval_is_destructive(&approval.title);
                                let message_id = msg.id;
                                let approval_for_decline = approval.clone();
                                let approval_for_approve = approval.clone();
                                let mut buttons = div()
                                        .mt_1()
                                        .flex()
                                        .flex_row()
                                        .gap_2()
                                        .child(
                                            div()
                                                .id(format!("approval-decline-{}", approval.id))
                                                .px_3()
                                                .py_1()
                                                .rounded_md()
                                                .border_1()
                                                .border_color(rgb(BORDER))
                                                .text_color(rgb(TEXT_PRIMARY))
                                                .cursor_pointer()
                                                .hover(|s| s.bg(rgb(BORDER)))
                                                .on_click(cx.listener(move |this, _, _, cx| {
                                                    this.answer_approval(
                                                        cx,
                                                        message_id,
                                                        approval_for_decline.clone(),
                                                        false,
                                                    )
                                                }))
                                                .child(decline_label),
                                        );
                                if !incomplete {
                                    buttons = buttons.child(
                                            div()
                                                .id(format!("approval-approve-{}", approval.id))
                                                .px_3()
                                                .py_1()
                                                .rounded_md()
                                                .bg(rgb(if destructive {
                                                    BG_DANGER
                                                } else {
                                                    BG_ACCENT
                                                }))
                                                .text_color(rgb(if destructive {
                                                    0xffffff
                                                } else {
                                                    TEXT_ON_ACCENT
                                                }))
                                                .cursor_pointer()
                                                .hover(|s| {
                                                    s.bg(rgb(if destructive {
                                                        0xa84444
                                                    } else {
                                                        0xb4befe
                                                    }))
                                                })
                                                .on_click(cx.listener(move |this, _, _, cx| {
                                                    this.answer_approval(
                                                        cx,
                                                        message_id,
                                                        approval_for_approve.clone(),
                                                        true,
                                                    )
                                                }))
                                                .child(approve_label),
                                    );
                                }
                                card = card.child(buttons);
                            }
                        }
                        card
                    }
                    None => div(),
                };
                // Attachment file actions (D12): name + Save /
                // Open / Copy per artifact. Rows render from
                // MessageView.attachments; servers that do not
                // serialize them yet simply show no rows.
                let mut attachments_div = div().flex().flex_col().gap_1();
                for att in &msg.attachments {
                    let att_name = att.name.clone().unwrap_or_else(|| "download".to_string());
                    let att_for_save = att.clone();
                    let att_for_open = att.clone();
                    let att_for_copy = att.clone();
                    let att_key = att
                        .id
                        .map(|id| id.to_string())
                        .unwrap_or_else(|| "none".to_string());
                    attachments_div = attachments_div.child(
                        div()
                            .mt_1()
                            .flex()
                            .flex_row()
                            .items_center()
                            .gap_2()
                            .child(div().text_sm().text_color(rgb(TEXT_MUTED)).child(att_name))
                            .child(
                                div()
                                    .id(format!("att-save-{att_key}"))
                                    .px_2()
                                    .py_1()
                                    .rounded_md()
                                    .bg(rgb(BG_USER_MSG))
                                    .text_color(rgb(TEXT_PRIMARY))
                                    .cursor_pointer()
                                    .hover(|s| s.bg(rgb(BORDER)))
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        this.save_attachment(att_for_save.clone(), cx)
                                    }))
                                    .child("Save"),
                            )
                            .child(
                                div()
                                    .id(format!("att-open-{att_key}"))
                                    .px_2()
                                    .py_1()
                                    .rounded_md()
                                    .bg(rgb(BG_USER_MSG))
                                    .text_color(rgb(TEXT_PRIMARY))
                                    .cursor_pointer()
                                    .hover(|s| s.bg(rgb(BORDER)))
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        this.stage_attachment(att_for_open.clone(), false, cx)
                                    }))
                                    .child("Open"),
                            )
                            .child(
                                div()
                                    .id(format!("att-copy-{att_key}"))
                                    .px_2()
                                    .py_1()
                                    .rounded_md()
                                    .bg(rgb(BG_USER_MSG))
                                    .text_color(rgb(TEXT_PRIMARY))
                                    .cursor_pointer()
                                    .hover(|s| s.bg(rgb(BORDER)))
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        this.stage_attachment(att_for_copy.clone(), true, cx)
                                    }))
                                    .child("Copy path"),
                            ),
                    );
                }
                let rendered_text = msg
                    .display_text
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(&msg.text)
                    .to_string();
                let presentation = msg
                    .presentation
                    .as_ref()
                    .map(|value| self.render_presentation(msg.id, value, cx));
                let mut bubble = div()
                    .w_full()
                    .flex()
                    .flex_col()
                    .gap_1()
                    .rounded_md()
                    .px_4()
                    .py_3()
                    .bg(rgb(if is_user {
                        BG_USER_MSG
                    } else {
                        BG_ASSISTANT_MSG
                    }))
                    .child(div().text_sm().text_color(rgb(TEXT_MUTED)).child(header))
                    .when(!rendered_text.is_empty(), |bubble| {
                        bubble.child(div().text_color(rgb(TEXT_PRIMARY)).child(rendered_text))
                    })
                    .children(presentation)
                    .child(approval_div)
                    .child(attachments_div);
                if scroll_target == Some(msg.id) {
                    // D15 deeplink focus anchor: highlight once.
                    // Pixel scrolling needs a scroll handle the
                    // message list does not expose yet (named
                    // manual-smoke remainder in main.rs).
                    bubble = bubble.border_1().border_color(rgb(BG_ACCENT));
                }
                bubble
            }));

        let send_label = if self.state.is_sending() {
            "Sending…"
        } else {
            "Send"
        };
        let send_button = div().id("send-button");
        #[cfg(test)]
        let send_button = send_button.debug_selector(|| "send-button".into());
        let compose = div()
            .w_full()
            .flex()
            .flex_row()
            .items_start()
            .gap_2()
            .p_3()
            .bg(rgb(BG_PANEL))
            .border_t_1()
            .border_color(rgb(BORDER))
            .child(div().flex_1().child(self.input.clone()))
            .child(
                send_button
                    .h(ui_rem(38.))
                    .px_4()
                    .flex()
                    .items_center()
                    .rounded_md()
                    .bg(rgb(BG_ACCENT))
                    .text_color(rgb(TEXT_ON_ACCENT))
                    .cursor_pointer()
                    .hover(|s| s.bg(rgb(0xb4befe)))
                    .on_click(cx.listener(|this, _, _, cx| this.send_draft(cx)))
                    .child(send_label),
            );

        let feedback_panel = if self.show_feedback {
            self.render_feedback_panel(cx)
        } else {
            // Zero-size placeholder keeps the column type stable.
            div()
        };
        let main_column = if self.setup.is_active() || self.setup.failed_message().is_some() {
            div()
                .flex_1()
                .min_w_0()
                .min_h_0()
                .flex()
                .flex_row()
                .child(self.render_setup_panel(cx))
        } else {
            div()
                .flex_1()
                .min_w_0()
                .min_h_0()
                .flex()
                .flex_col()
                .child(messages)
                .child(div().flex_shrink_0().child(feedback_panel))
                .child(div().flex_shrink_0().child(compose))
        };

        let content = div()
            .size_full()
            .flex()
            .flex_col()
            .bg(rgb(BG_APP))
            .text_color(rgb(TEXT_PRIMARY))
            .child(div().flex_shrink_0().child(titlebar))
            .child(div().flex_shrink_0().child(banner))
            .child(
                // Flex items default to their content's height; min 0 lets
                // the body shrink to the window so its parts scroll.
                div()
                    .flex_1()
                    .min_h_0()
                    .overflow_hidden()
                    .flex()
                    .flex_row()
                    .child(sidebar)
                    .child(main_column),
            );
        window_frame(content, decorations, window)
    }
}

/// Window title (task switchers, the compositor's own frame).
const WINDOW_TITLE: &str = "nod";
/// Wayland/X11 application id: groups the window with its desktop entry.
const WINDOW_APP_ID: &str = "nod";

/// Wraps the view in a self-drawn frame when the compositor gives
/// the window none (client-side decorations): a border that resizes
/// the window from every edge and corner, with the matching cursor.
/// Tiled (snapped or maximized) sides get no border. With a
/// compositor frame the content is returned untouched.
fn window_frame(content: gpui::Div, decorations: Decorations, window: &Window) -> gpui::AnyElement {
    let Decorations::Client { tiling } = decorations else {
        return content.into_any_element();
    };
    let border = ui_px(window, crate::state::UI_RESIZE_BORDER_PX);
    let tiled = [tiling.top, tiling.right, tiling.bottom, tiling.left];
    let edge_at = move |pos: Point<Pixels>, window: &Window| {
        let size = window.window_bounds().get_bounds().size;
        crate::state::frame_edge(
            f32::from(pos.x),
            f32::from(pos.y),
            f32::from(size.width),
            f32::from(size.height),
            f32::from(border),
            tiled,
        )
        .map(resize_edge)
    };
    div()
        .id("window-frame")
        .size_full()
        .bg(rgb(BORDER))
        .when(!tiling.top, |d| d.pt(border))
        .when(!tiling.right, |d| d.pr(border))
        .when(!tiling.bottom, |d| d.pb(border))
        .when(!tiling.left, |d| d.pl(border))
        .child(
            canvas(
                |bounds, window, _| window.insert_hitbox(bounds, HitboxBehavior::Normal),
                move |_, hitbox, window, _| {
                    if let Some(edge) = edge_at(window.mouse_position(), window) {
                        window.set_cursor_style(resize_cursor(edge), &hitbox);
                    }
                },
            )
            .size_full()
            .absolute()
            .top_0()
            .left_0(),
        )
        .on_mouse_move(|_, window, _| window.refresh())
        .on_mouse_down(MouseButton::Left, move |event, window, _| {
            if let Some(edge) = edge_at(event.position, window) {
                window.start_window_resize(edge);
            }
        })
        .child(content)
        .into_any_element()
}

fn resize_edge(edge: crate::state::FrameEdge) -> ResizeEdge {
    use crate::state::FrameEdge;
    match edge {
        FrameEdge::Top => ResizeEdge::Top,
        FrameEdge::TopRight => ResizeEdge::TopRight,
        FrameEdge::Right => ResizeEdge::Right,
        FrameEdge::BottomRight => ResizeEdge::BottomRight,
        FrameEdge::Bottom => ResizeEdge::Bottom,
        FrameEdge::BottomLeft => ResizeEdge::BottomLeft,
        FrameEdge::Left => ResizeEdge::Left,
        FrameEdge::TopLeft => ResizeEdge::TopLeft,
    }
}

fn resize_cursor(edge: ResizeEdge) -> CursorStyle {
    match edge {
        ResizeEdge::Top | ResizeEdge::Bottom => CursorStyle::ResizeUpDown,
        ResizeEdge::Left | ResizeEdge::Right => CursorStyle::ResizeLeftRight,
        ResizeEdge::TopLeft | ResizeEdge::BottomRight => CursorStyle::ResizeUpLeftDownRight,
        ResizeEdge::TopRight | ResizeEdge::BottomLeft => CursorStyle::ResizeUpRightDownLeft,
    }
}

/// Minimize, maximize/restore and close, drawn by the app when the
/// compositor provides no frame. Close quits (see `run`).
fn window_control_buttons(window: &Window) -> gpui::Div {
    let maximized = window.is_maximized();
    let button = |id: &'static str| {
        div()
            .id(id)
            .w(ui_rem(36.))
            .h(ui_rem(28.))
            .flex()
            .items_center()
            .justify_center()
            .rounded_md()
            .cursor_pointer()
    };
    let line = |w: f32, h: f32| div().w(ui_rem(w)).h(ui_rem(h)).bg(rgb(TEXT_PRIMARY));
    let square = |side: f32| {
        div()
            .size(ui_rem(side))
            .border_1()
            .border_color(rgb(TEXT_PRIMARY))
    };
    let maximize_icon = if maximized {
        // Restore: two overlapping squares.
        div()
            .relative()
            .size(ui_rem(12.))
            .child(square(9.).absolute().top(ui_rem(0.)).right(ui_rem(0.)))
            .child(
                square(9.)
                    .absolute()
                    .bottom(ui_rem(0.))
                    .left(ui_rem(0.))
                    .bg(rgb(BG_PANEL)),
            )
    } else {
        div().child(square(11.))
    };
    div()
        .flex()
        .flex_row()
        .items_center()
        .gap_1()
        .ml_2()
        .child(
            button("window-minimize")
                .hover(|s| s.bg(rgb(BG_USER_MSG)))
                .on_click(|_, window, _| window.minimize_window())
                .child(line(11., 1.5)),
        )
        .child(
            button("window-maximize")
                .hover(|s| s.bg(rgb(BG_USER_MSG)))
                .on_click(|_, window, _| window.zoom_window())
                .child(maximize_icon),
        )
        .child(
            button("window-close")
                .hover(|s| s.bg(rgb(BG_DANGER)))
                .on_click(|_, window, _| window.remove_window())
                .text_color(rgb(TEXT_PRIMARY))
                .text_lg()
                .child("\u{00d7}"),
        )
}

/// Everything the chat view needs, resolved before the window
/// opens: the client when one exists (remote mode, or never in
/// local mode), the chosen mode, the shared server-owner slot, the
/// seeded state, and whether background work starts at once.
pub struct RunSeed {
    pub client: Option<NodClient>,
    pub mode: ModeChoice,
    pub server: Arc<Mutex<Option<ServerProcess>>>,
    /// Embedded Postgres owner slot (D3a), app-lifetime like
    /// `server`; shut down in [`run`] after the server slot.
    pub pg: Arc<Mutex<Option<PgProcess>>>,
    pub state: AppState,
    pub start_background: bool,
    /// Persisted preferences (D11) from the settings file.
    pub prefs: DesktopPrefs,
    /// True only on a genuine first run (D5): no saved config
    /// and no env-forced mode. The view holds its launch until
    /// the setup panel continues.
    pub first_run: bool,
    /// Already-parsed `nod://open…` path from this process's
    /// argv (D15), applied at window build.
    pub initial_path: Option<String>,
    /// False with `--background` (D15): do not activate the
    /// window on open.
    pub activate_on_open: bool,
    /// Settings file path, captured for every later persist.
    pub config_path: PathBuf,
}

/// Opens the single chat window for `seed` and runs the GPUI app
/// until the window quits. Keybindings mirror the GPUI core input
/// example plus Enter-to-send in the compose field. The master
/// server-owner slot lives in the `application().run` closure (app
/// lifetime); after the app quits the child is shut down explicitly
/// (`ServerProcess::shutdown`; its `Drop` is the panic backstop).
pub fn run(seed: RunSeed) {
    let RunSeed {
        client,
        mode,
        server,
        pg,
        state,
        start_background,
        prefs,
        first_run,
        initial_path,
        activate_on_open,
        config_path,
    } = seed;
    let server_slot = Arc::clone(&server);
    let pg_slot = Arc::clone(&pg);
    application().run(move |cx: &mut App| {
        cx.bind_keys([
            KeyBinding::new("enter", SubmitMessage, Some("TextInput")),
            KeyBinding::new("backspace", Backspace, None),
            KeyBinding::new("delete", Delete, None),
            KeyBinding::new("left", Left, None),
            KeyBinding::new("right", Right, None),
            KeyBinding::new("shift-left", SelectLeft, None),
            KeyBinding::new("shift-right", SelectRight, None),
            KeyBinding::new("cmd-a", SelectAll, None),
            KeyBinding::new("cmd-v", Paste, None),
            KeyBinding::new("cmd-c", Copy, None),
            KeyBinding::new("cmd-x", Cut, None),
            KeyBinding::new("home", Home, None),
            KeyBinding::new("end", End, None),
            KeyBinding::new("ctrl-cmd-space", ShowCharacterPalette, None),
        ]);
        cx.on_action(|_: &Quit, cx| cx.quit());
        // The tray and the local server belong to the one chat window,
        // so closing it (frame button, compositor close, Alt+F4) quits
        // the app; the server is shut down after `run` returns.
        cx.on_window_closed(|cx, _| {
            if cx.windows().is_empty() {
                cx.quit();
            }
        })
        .detach();
        cx.bind_keys([KeyBinding::new("cmd-q", Quit, None)]);

        // Size the first window from the primary display: the auto
        // UI scale (x stored zoom) and a share of the screen.
        let (scale, screen) = match cx.primary_display() {
            Some(display) => {
                let screen = display.bounds().size;
                let (w, h) = (f32::from(screen.width), f32::from(screen.height));
                (crate::state::effective_ui_scale(w, h, prefs.zoom), (w, h))
            }
            None => (clamped_zoom(prefs.zoom), (0.0, 0.0)),
        };
        let (width, height) = crate::state::initial_window_size(screen.0, screen.1, scale);
        let bounds = Bounds::centered(None, size(px(width), px(height)), cx);
        cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                titlebar: Some(TitlebarOptions {
                    title: Some(WINDOW_TITLE.into()),
                    ..Default::default()
                }),
                app_id: Some(WINDOW_APP_ID.to_string()),
                // Ask for the compositor's own frame. Where it has none
                // (WSLg, GNOME on Wayland) GPUI reports client-side
                // decorations and `ChatView::render` draws the frame.
                window_decorations: Some(WindowDecorations::Server),
                window_min_size: Some(size(
                    px(crate::state::UI_MIN_WINDOW.0 * scale),
                    px(crate::state::UI_MIN_WINDOW.1 * scale),
                )),
                ..Default::default()
            },
            move |window, cx| {
                let view = cx.new(|cx| {
                    ChatView::build(
                        client.clone(),
                        mode.clone(),
                        Arc::clone(&server),
                        Arc::clone(&pg),
                        state.clone(),
                        start_background,
                        prefs.clone(),
                        first_run,
                        initial_path.clone(),
                        config_path.clone(),
                        cx,
                    )
                });
                let input_handle = view.read(cx).input.read(cx).focus_handle.clone();
                window.focus(&input_handle, cx);
                view
            },
        )
        .detach_and_log_err(cx);
        cx.activate(activate_on_open);
    });
    if let Ok(mut slot) = server_slot.lock()
        && let Some(mut process) = slot.take()
        && let Err(e) = process.shutdown()
    {
        eprintln!("nod-desktop: {e}");
    }
    // Postgres stops after the server (the server may still be
    // wrapping up against it during its own shutdown).
    if let Ok(mut slot) = pg_slot.lock()
        && let Some(mut pg) = slot.take()
        && let Err(e) = pg.shutdown()
    {
        eprintln!("nod-desktop: {e}");
    }
}

fn current_platform() -> Platform {
    if cfg!(target_os = "linux") {
        Platform::Linux
    } else if cfg!(target_os = "macos") {
        Platform::MacOs
    } else if cfg!(target_os = "windows") {
        Platform::Windows
    } else {
        Platform::Other
    }
}

fn env_value(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

/// Saved-config path: `NOD_DESKTOP_CONFIG` override when set,
/// else the platform default (`state::default_config_path`).
fn saved_config_path() -> PathBuf {
    if let Some(path) = env_value("NOD_DESKTOP_CONFIG") {
        return PathBuf::from(path.trim());
    }
    default_config_path(
        current_platform(),
        env_value("XDG_CONFIG_HOME").as_deref(),
        env_value("HOME").as_deref(),
        env_value("APPDATA").as_deref(),
    )
}

/// Reads and parses the saved config. A missing file is `Ok(None)`;
/// a malformed or unreadable file is a typed error naming the path
/// (surfaced in the window, never silently ignored). Legacy D4
/// bare-config reader, kept for the file-format tests; production
/// paths read [`load_desktop_settings`].
#[allow(dead_code)]
fn load_saved_config(path: &Path) -> Result<Option<SavedConfig>, ConfigError> {
    match std::fs::read_to_string(path) {
        Ok(json) => parse_saved_config(&json).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(ConfigError::Io(format!("{}: {e}", path.display()))),
    }
}

/// Writes the saved config, creating the parent directory `0700`
/// and the file `0600` on Unix (the file holds the remote token).
/// Called by the sidebar remote-server settings section (D4) on
/// save / use-local; token secrecy on disk is the 0600 file (OS
/// keystore sealing is a labelled follow-up — see
/// `save_remote_connection`). Legacy bare-config writer kept
/// for the file-format tests; production paths write
/// [`save_desktop_settings`].
#[allow(dead_code)]
fn save_saved_config(path: &Path, config: &SavedConfig) -> Result<(), ConfigError> {
    let json = saved_config_to_json(config)?;
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| ConfigError::Io(format!("{}: {e}", parent.display())))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| ConfigError::Io(format!("{}: {e}", path.display())))?;
        file.write_all(json.as_bytes())
            .and_then(|()| file.write_all(b"\n"))
            .map_err(|e| ConfigError::Io(format!("{}: {e}", path.display())))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, format!("{json}\n"))
            .map_err(|e| ConfigError::Io(format!("{}: {e}", path.display())))?;
    }
    Ok(())
}

/// Reads the version-2 settings envelope (D11), accepting
/// legacy bare D4 configs. A missing file is the default
/// (local mode, default prefs); malformed content is a typed
/// error naming the path.
fn load_desktop_settings(path: &Path) -> Result<DesktopSettings, ConfigError> {
    match std::fs::read_to_string(path) {
        Ok(json) => parse_desktop_settings(&json),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok(DesktopSettings::from_saved(SavedConfig::Local))
        }
        Err(e) => Err(ConfigError::Io(format!("{}: {e}", path.display()))),
    }
}

/// Atomically replaces the version-2 settings envelope. Its parent directory
/// uses `0700` and the file uses `0600` on Unix because it can contain a token.
fn save_desktop_settings(path: &Path, settings: &DesktopSettings) -> Result<(), ConfigError> {
    let mut json = desktop_settings_to_json(settings)?;
    json.push('\n');
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let mut dir = std::fs::DirBuilder::new();
        dir.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(parent)
            .map_err(|e| ConfigError::Io(format!("{}: {e}", parent.display())))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))
                .map_err(|e| ConfigError::Io(format!("{}: {e}", parent.display())))?;
        }
    }
    crate::launch::replace_bytes_atomic_0600(path, json.as_bytes())
        .map_err(|e| ConfigError::Io(format!("{}: {e}", path.display())))
}

/// Directory holding the instance lockfile + IPC request file
/// (D15): the settings file's parent directory.
fn instance_dir() -> PathBuf {
    let path = saved_config_path();
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn error_seed(
    server: Arc<Mutex<Option<ServerProcess>>>,
    pg: Arc<Mutex<Option<PgProcess>>>,
    mode: ModeChoice,
    message: String,
) -> RunSeed {
    eprintln!("nod-desktop: {message}");
    let mut state = AppState::new();
    state.fail(message);
    RunSeed {
        client: None,
        mode,
        server,
        pg,
        state,
        start_background: false,
        prefs: DesktopPrefs::default(),
        first_run: false,
        initial_path: None,
        activate_on_open: true,
        config_path: saved_config_path(),
    }
}

/// Resolves mode + client for this launch. Never fails: config and
/// client-construction errors become an `Error`-seeded window whose
/// Retry re-resolves (the file may have been fixed meanwhile).
/// Local mode seeds `StartingServer` with no client; the view's
/// launch task spawns the bundled server (see `launch_local`).
fn resolve_seed(initial_path: Option<String>) -> RunSeed {
    let server = Arc::new(Mutex::new(None));
    let pg = Arc::new(Mutex::new(None));
    let path = saved_config_path();
    let saved_exists = path.exists();
    let settings = match load_desktop_settings(&path) {
        Ok(settings) => settings,
        Err(e) => {
            return error_seed(
                server,
                pg,
                ModeChoice::Local,
                format!("{e} (config file: {})", path.display()),
            );
        }
    };
    let saved = settings.connection.clone();
    let prefs = settings.prefs.clone();
    let env = ModeEnv {
        mode: env_value("NOD_DESKTOP_MODE"),
        url: env_value("NOD_DESKTOP_URL"),
        token: env_value("NOD_DESKTOP_TOKEN"),
    };
    let env_forced = env.mode.is_some() || env.url.is_some();
    let mode = match resolve_mode(&env, Some(&saved)) {
        Ok(mode) => mode,
        Err(e) => return error_seed(server, pg, ModeChoice::Local, e.to_string()),
    };
    let first_run = needs_first_run_setup(saved_exists, env_forced);
    match &mode {
        ModeChoice::Local => {
            let mut state = AppState::new();
            if !first_run {
                state.begin_start();
            }
            RunSeed {
                client: None,
                mode,
                server,
                pg,
                state,
                start_background: true,
                prefs,
                first_run,
                initial_path,
                activate_on_open: true,
                config_path: path,
            }
        }
        ModeChoice::Remote(connection) => {
            match NodClient::new(
                connection.url(),
                Auth::Bearer(connection.token().to_string()),
            ) {
                Ok(client) => RunSeed {
                    client: Some(client),
                    mode,
                    server,
                    pg,
                    state: AppState::new(),
                    start_background: true,
                    prefs,
                    first_run: false,
                    initial_path,
                    activate_on_open: true,
                    config_path: path,
                },
                Err(e) => error_seed(server, pg, mode, e.to_string()),
            }
        }
    }
}

/// Resolves the launch mode from env + saved config and runs the
/// window. Local mode (the default) spawns the bundled server via
/// `crate::launch` with a per-launch desktop token, then boots
/// against it; remote mode uses the saved/env URL + Bearer token
/// and spawns nothing. Any resolution failure still opens the
/// window with the reason in its banner and a Retry button.
///
/// Single-instance (D15): the flock is taken before any window
/// opens. A second instance writes its parsed argv request
/// (`--quit` / `--background` / `nod://open…`) to the IPC file
/// and exits without opening a window, like upstream; the
/// primary applies it on its poll tick. Lock-acquisition
/// failure fails open with a logged reason (a stale lock file
/// must never brick the app — flock itself cannot go stale,
/// only a live holder blocks).
pub fn run_from_env() {
    let argv: Vec<String> = std::env::args().collect();
    let parsed = parse_launch_args(&argv, DEEPLINK_PAGES);
    let dir = instance_dir();
    match crate::platform::try_acquire_instance(&dir) {
        Ok(crate::platform::InstanceAcquire::Secondary) => {
            if let Err(error) = crate::platform::write_instance_request(
                &dir,
                parsed.deeplink.as_deref(),
                parsed.quit,
                parsed.background,
            ) {
                eprintln!("nod-desktop: could not notify the running instance: {error}");
            }
            return;
        }
        Ok(crate::platform::InstanceAcquire::Primary(lock)) => {
            // Process-lifetime lock: leaked deliberately so the
            // file stays locked until exit (drop would unlock).
            std::mem::forget(lock);
        }
        Err(error) => {
            eprintln!("nod-desktop: single-instance lock unavailable ({error}); starting anyway");
        }
    }
    let mut seed = resolve_seed(parsed.deeplink.clone());
    if parsed.background {
        seed.activate_on_open = false;
    }
    run(seed);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::MessageView;
    use gpui::TestAppContext;
    use nod_shared::Configuration;

    fn test_client() -> NodClient {
        NodClient::new(
            "http://127.0.0.1:9",
            crate::client::Auth::Bearer("test-token".to_string()),
        )
        .unwrap()
    }

    fn msg(text: &str, role: MessageRole) -> MessageView {
        MessageView {
            id: uuid::Uuid::new_v4(),
            role,
            text: text.to_string(),
            display_text: None,
            reply_to_message_id: None,
            presentation: None,
            turn_id: None,
            created_at: "2026-12-10T12:00:00Z".to_string(),
            approval: None,
            attachments: Vec::new(),
        }
    }

    fn ready_state(messages: Vec<MessageView>) -> AppState {
        let mut state = AppState::new();
        state.apply_session(crate::client::Session {
            settings: crate::client::SessionSettings {
                theme: "system".to_string(),
                onboarding_completed: true,
            },
            capabilities: crate::client::SessionCapabilities::default(),
        });
        state.apply_configuration(Configuration {
            llm_ready: true,
            ..Configuration::default()
        });
        state.apply_state(StateResponse {
            thread_id: uuid::Uuid::new_v4(),
            messages,
            has_more: false,
        });
        state
    }

    #[gpui::test]
    fn preseeded_state_renders_without_server(cx: &mut TestAppContext) {
        let view = cx.new(|cx| {
            ChatView::with_initial_state(
                test_client(),
                ready_state(vec![
                    msg("hello", MessageRole::User),
                    msg("hi there", MessageRole::Assistant),
                ]),
                cx,
            )
        });
        let (count, thread) = view.read_with(cx, |view, _| {
            (view.state.visible_messages().len(), view.state.thread_id())
        });
        assert_eq!(count, 2);
        assert!(thread.is_some());
    }

    #[cfg(debug_assertions)]
    #[gpui::test]
    fn presentation_only_answer_paints_the_order_reference(cx: &mut TestAppContext) {
        let message: MessageView = serde_json::from_value(serde_json::json!({
            "id": uuid::Uuid::new_v4(),
            "role": "assistant",
            "text": "",
            "createdAt": "2026-12-10T12:00:00Z",
            "presentation": {
                "version": 1,
                "type": "facts",
                "title": "Order lookup",
                "reference": {"label": "Order", "value": "A1"}
            }
        }))
        .unwrap();
        let (_, vcx) = cx.add_window_view(|_, cx| {
            ChatView::with_initial_state(test_client(), ready_state(vec![message]), cx)
        });
        let bounds = vcx
            .debug_bounds("presentation:Order · A1")
            .expect("order reference paints in the message bubble");
        assert!(bounds.size.width > px(0.) && bounds.size.height > px(0.));
    }

    #[gpui::test]
    fn empty_submit_is_noop(cx: &mut TestAppContext) {
        let view =
            cx.new(|cx| ChatView::with_initial_state(test_client(), ready_state(vec![]), cx));
        view.update(cx, |view, cx| view.send_draft(cx));
        view.read_with(cx, |view, _| {
            assert!(!view.state.is_sending());
            assert!(view.state.echoes().is_empty());
        });
    }

    #[gpui::test]
    fn enter_action_sends_and_echoes(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let (view, vcx) = cx.add_window_view(|_, cx| {
            ChatView::with_initial_state(test_client(), ready_state(vec![]), cx)
        });
        let input = view.read_with(vcx, |view, _| view.input.clone());
        input.update(vcx, |input, cx| input.set_content("hello nod", cx));
        let focus_handle = input.read_with(vcx, |input, _| input.focus_handle.clone());
        vcx.update(|window, cx| {
            focus_handle.dispatch_action(&SubmitMessage, window, cx);
        });
        vcx.run_until_parked();
        view.read_with(vcx, |view, _| {
            // The send itself targets an unreachable test server, so
            // it fails: draft and idempotency key are preserved.
            assert_eq!(view.state.draft(), "hello nod");
            assert!(!view.state.is_sending());
            assert!(view.state.last_error().is_some());
        });
    }

    #[cfg(debug_assertions)]
    #[gpui::test]
    fn send_button_click_preserves_draft_on_failure(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let (view, vcx) = cx.add_window_view(|_, cx| {
            ChatView::with_initial_state(test_client(), ready_state(vec![]), cx)
        });
        let input = view.read_with(vcx, |view, _| view.input.clone());
        input.update(vcx, |input, cx| input.set_content("retry me", cx));
        let bounds = vcx
            .debug_bounds("send-button")
            .expect("send button is painted");
        vcx.simulate_click(bounds.center(), gpui::Modifiers::default());
        vcx.run_until_parked();
        view.read_with(vcx, |view, cx| {
            assert!(view.state.last_error().is_some(), "click tried to send");
            assert!(!view.state.is_sending());
            assert_eq!(view.state.draft(), "retry me");
            let content = view.input.read(cx).content_string();
            assert_eq!(content, "retry me", "input keeps text for retry");
        });
    }

    fn serve_test_requests(
        count: usize,
        mut respond: impl FnMut(&str) -> (&'static str, String) + Send + 'static,
    ) -> (NodClient, std::thread::JoinHandle<()>) {
        use std::io::{self, BufRead, BufReader, Read, Write};
        use std::net::TcpListener;
        use std::time::Instant;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = NodClient::new(&url, Auth::Bearer("test-token".into())).unwrap();
        let server = std::thread::spawn(move || {
            for _ in 0..count {
                let deadline = Instant::now() + Duration::from_secs(10);
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            assert!(
                                Instant::now() < deadline,
                                "timed out waiting for test request"
                            );
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => panic!("accept test request: {error}"),
                    }
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut content_length = 0;
                loop {
                    let mut header = String::new();
                    assert_ne!(
                        reader.read_line(&mut header).unwrap(),
                        0,
                        "incomplete HTTP headers"
                    );
                    if header == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = header.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        content_length = value.trim().parse().unwrap();
                    }
                }
                assert_eq!(
                    io::copy(&mut reader.take(content_length), &mut io::sink()).unwrap(),
                    content_length
                );
                let (content_type, body) = respond(&request);
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        (client, server)
    }

    fn drive_until(
        cx: &mut TestAppContext,
        view: &Entity<ChatView>,
        condition: impl Fn(&ChatView) -> bool,
    ) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            cx.run_until_parked();
            if view.read_with(cx, |view, _| condition(view)) {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "desktop did not finish processing the test requests"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[cfg(debug_assertions)]
    #[gpui::test]
    fn send_button_click_succeeds_and_echoes_against_loopback(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let thread_id = uuid::Uuid::new_v4();
        let msg_id = uuid::Uuid::new_v4();
        let turn_id = uuid::Uuid::new_v4();
        let (state_requested, state_request) = std::sync::mpsc::channel();
        let (release_state, state_release) = std::sync::mpsc::channel();
        let (client, server) = serve_test_requests(3, move |request| {
            let body = if request.starts_with("POST /api/messages ") {
                serde_json::json!({"messageId": msg_id, "turnId": turn_id, "threadId": thread_id})
                    .to_string()
            } else if request.starts_with("GET /api/state ") {
                state_requested.send(()).unwrap();
                state_release.recv_timeout(Duration::from_secs(10)).unwrap();
                serde_json::json!({
                    "threadId": thread_id,
                    "hasMore": false,
                    "messages": [{
                        "id": msg_id,
                        "role": "user",
                        "text": "hello loopback",
                        "turnId": turn_id,
                        "createdAt": "2026-12-10T12:00:00Z"
                    }]
                })
                .to_string()
            } else if request.starts_with("GET /api/configuration ") {
                serde_json::to_string(&Configuration::default()).unwrap()
            } else {
                panic!("unexpected test request: {request}");
            };
            ("application/json", body)
        });

        let mut initial = ready_state(vec![]);
        initial.apply_state(StateResponse {
            thread_id,
            messages: vec![],
            has_more: false,
        });
        let (view, vcx) =
            cx.add_window_view(|_, cx| ChatView::with_initial_state(client, initial, cx));
        let input = view.read_with(vcx, |view, _| view.input.clone());
        input.update(vcx, |input, cx| input.set_content("hello loopback", cx));
        let bounds = vcx
            .debug_bounds("send-button")
            .expect("send button is painted");
        vcx.simulate_click(bounds.center(), gpui::Modifiers::default());
        drive_until(cx, &view, |view| {
            view.refreshing && !view.state.is_sending()
        });
        state_request.recv_timeout(Duration::from_secs(5)).unwrap();
        view.read_with(cx, |view, cx| {
            assert_eq!(view.state.draft(), "");
            assert_eq!(view.input.read(cx).content_string(), "");
            assert!(
                view.state.messages().is_empty(),
                "state response is still held"
            );
            let visible = view.state.visible_messages();
            assert_eq!(visible.len(), 1);
            assert_eq!(visible[0].id, msg_id);
            assert_eq!(visible[0].text, "hello loopback");
            assert!(
                visible[0].created_at.is_empty(),
                "the visible message is the local echo"
            );
        });

        release_state.send(()).unwrap();
        drive_until(cx, &view, |view| !view.refreshing);
        view.read_with(cx, |view, _| {
            assert_eq!(view.state.messages()[0].id, msg_id);
            assert!(view.state.echoes().is_empty());
            assert!(view.state.last_error().is_none());
        });
        server.join().unwrap();
    }

    #[gpui::test]
    fn server_refresh_event_clears_the_unconfigured_model_banner(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let mut initial = ready_state(vec![]);
        initial.apply_configuration(Configuration::default());
        let thread_id = initial.thread_id().unwrap();
        let (client, server) = serve_test_requests(3, move |request| {
            if request.starts_with("GET /api/events ") {
                (
                    "text/event-stream",
                    "event: refresh\ndata: {}\n\n".to_string(),
                )
            } else if request.starts_with("GET /api/state ") {
                (
                    "application/json",
                    serde_json::json!({"threadId": thread_id, "messages": [], "hasMore": false})
                        .to_string(),
                )
            } else if request.starts_with("GET /api/configuration ") {
                (
                    "application/json",
                    serde_json::to_string(&Configuration {
                        llm_ready: true,
                        ..Configuration::default()
                    })
                    .unwrap(),
                )
            } else {
                panic!("unexpected test request: {request}");
            }
        });
        let view = cx.new(|cx| ChatView::with_initial_state(client, initial, cx));
        assert!(view.read_with(cx, |view, _| {
            view.banner_lines()
                .iter()
                .any(|line| line.starts_with("No model"))
        }));
        view.update(cx, |view, cx| view.start_events_task(cx));
        drive_until(cx, &view, |view| view.state.llm_ready() == Some(true));
        assert!(!view.read_with(cx, |view, _| {
            view.banner_lines()
                .iter()
                .any(|line| line.starts_with("No model"))
        }));
        server.join().unwrap();
    }

    #[test]
    fn banner_and_status_follow_state() {
        let mut state = AppState::new();
        state.apply_session(crate::client::Session {
            settings: crate::client::SessionSettings {
                theme: "system".to_string(),
                onboarding_completed: false,
            },
            capabilities: crate::client::SessionCapabilities::default(),
        });
        state.apply_configuration(Configuration {
            llm_ready: false,
            ..Configuration::default()
        });
        // banner_lines/status_text are view methods; exercise the
        // state predicates they read.
        assert!(state.needs_onboarding());
        assert_eq!(state.llm_ready(), Some(false));
        assert!(state.is_connecting());
    }

    #[gpui::test]
    fn starting_and_failed_server_chrome_follow_state(cx: &mut TestAppContext) {
        let mut starting = AppState::new();
        starting.begin_start();
        let view = cx.new(|cx| ChatView::with_initial_state(test_client(), starting, cx));
        let (text, banner) = view.read_with(cx, |view, _| {
            (view.status_text(), view.banner_lines().join("\n"))
        });
        assert_eq!(text, "Starting server…");
        assert!(
            banner.contains("Starting the local Nod server"),
            "banner: {banner}"
        );

        let mut failed = AppState::new();
        failed.fail_start("Local server failed to start: exited (code 3): boom");
        let view = cx.new(|cx| ChatView::with_initial_state(test_client(), failed, cx));
        let (text, banner) = view.read_with(cx, |view, _| {
            (view.status_text(), view.banner_lines().join("\n"))
        });
        assert_eq!(text, "Server failed to start");
        assert!(
            banner.contains("Local server failed to start: exited (code 3): boom"),
            "banner must carry the launch reason incl. stderr tail: {banner}"
        );
    }

    #[gpui::test]
    fn incomplete_approval_cannot_be_accepted(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let approval = ApprovalView {
            id: uuid::Uuid::new_v4(),
            state: ApprovalState::Pending,
            title: "Run a workspace command".into(),
            app: None,
            slug: None,
            decline: None,
            fields: None,
            body: Some("partial".into()),
            body_cut: Some(true),
            card_question: None,
            failure: None,
        };
        let mut message = msg("confirm?", MessageRole::Assistant);
        let message_id = message.id;
        message.approval = Some(approval.clone());
        let view = cx
            .new(|cx| ChatView::with_initial_state(test_client(), ready_state(vec![message]), cx));
        view.update(cx, |view, cx| {
            view.answer_approval(cx, message_id, approval.clone(), true);
            assert!(!view.state.is_approval_in_flight(approval.id));
            view.answer_approval(cx, message_id, approval.clone(), false);
            assert!(view.state.is_approval_in_flight(approval.id));
        });
    }

    #[gpui::test]
    fn approval_answer_failure_clears_in_flight_and_records_error(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let approval = ApprovalView {
            id: uuid::Uuid::new_v4(),
            state: ApprovalState::Pending,
            title: "Send an email".to_string(),
            app: None,
            slug: None,
            decline: None,
            fields: None,
            body: None,
            body_cut: None,
            card_question: None,
            failure: None,
        };
        let approval_id = approval.id;
        let mut message = msg("confirm?", MessageRole::Assistant);
        let message_id = message.id;
        message.approval = Some(approval.clone());
        let view = cx
            .new(|cx| ChatView::with_initial_state(test_client(), ready_state(vec![message]), cx));

        view.update(cx, |view, cx| {
            view.answer_approval(cx, message_id, approval.clone(), true)
        });
        view.read_with(cx, |view, _| {
            assert!(
                view.state.is_approval_in_flight(approval_id),
                "first answer must mark the approval in flight"
            );
        });
        // Double-click while in flight is refused (no second POST;
        // the flag is the observable guard).
        view.update(cx, |view, cx| {
            view.answer_approval(cx, message_id, approval.clone(), false)
        });

        cx.run_until_parked();
        view.read_with(cx, |view, _| {
            // Test server is unreachable: the POST fails, the
            // in-flight mark clears, and the error is recorded
            // (a 409 approval_unavailable takes the same path).
            assert!(!view.state.is_approval_in_flight(approval_id));
            assert!(view.state.last_error().is_some());
        });
    }

    #[gpui::test]
    fn save_remote_with_invalid_values_records_error_and_keeps_fields(cx: &mut TestAppContext) {
        let view =
            cx.new(|cx| ChatView::with_initial_state(test_client(), ready_state(vec![]), cx));
        let url_input = view.read_with(cx, |view, _| view.remote_url_input.clone());
        url_input.update(cx, |input, cx| {
            input.set_content("http://nod.example.com", cx)
        });
        let token_input = view.read_with(cx, |view, _| view.remote_token_input.clone());
        token_input.update(cx, |input, cx| input.set_content("short", cx));

        view.update(cx, |view, cx| view.save_remote_connection(cx));

        view.read_with(cx, |view, cx| {
            let error = view.state.last_error().unwrap_or_default().to_string();
            assert!(
                error.contains("invalid remote server URL"),
                "typed validation error expected, got: {error}"
            );
            assert!(
                !error.contains("short"),
                "error must not echo the token field: {error}"
            );
            assert!(
                matches!(view.mode, ModeChoice::Local),
                "failed save must not switch mode"
            );
            let token = view.remote_token_input.read(cx).content_string();
            assert_eq!(token, "short", "failed save keeps fields for correction");
        });
    }

    #[test]
    fn saved_config_file_roundtrip_and_missing_is_none() {
        let unique = format!(
            "nod-desktop-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let dir = std::env::temp_dir().join(unique);
        let path = dir.join("nod-desktop").join("config.json");
        // Missing file resolves to no saved config.
        assert_eq!(load_saved_config(&path).unwrap(), None);

        let config = SavedConfig::Remote {
            url: "https://nod.example.com".to_string(),
            token: "A".repeat(43),
        };
        save_saved_config(&path, &config).unwrap();
        assert_eq!(load_saved_config(&path).unwrap(), Some(config.clone()));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let file_mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(file_mode & 0o777, 0o600, "config file must be 0600");
            let dir_mode = std::fs::metadata(path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(dir_mode & 0o777, 0o700, "config dir must be 0700");
        }

        // Malformed file is a typed error, not a silent default.
        std::fs::write(&path, "{not json").unwrap();
        assert!(matches!(
            load_saved_config(&path),
            Err(ConfigError::Malformed(_))
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn desktop_settings_file_roundtrip() {
        let unique = format!(
            "nod-desktop-settings-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let dir = std::env::temp_dir().join(unique);
        let path = dir.join("nod-desktop").join("config.json");
        // Missing file is the default (local + default prefs).
        let loaded = load_desktop_settings(&path).unwrap();
        assert_eq!(loaded.connection, SavedConfig::Local);
        assert_eq!(loaded.prefs, DesktopPrefs::default());

        let settings = DesktopSettings::new(
            SavedConfig::Local,
            DesktopPrefs {
                notifications: false,
                quiet_hours_enabled: true,
                ..DesktopPrefs::default()
            },
        );
        save_desktop_settings(&path, &settings).unwrap();
        assert_eq!(load_desktop_settings(&path).unwrap(), settings);
        let replacement = DesktopSettings::from_saved(SavedConfig::Local);
        save_desktop_settings(&path, &replacement).unwrap();
        assert_eq!(load_desktop_settings(&path).unwrap(), replacement);
        assert_eq!(
            std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
            1
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let file_mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(file_mode & 0o777, 0o600, "settings file must be 0600");
            let dir_mode = std::fs::metadata(path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(dir_mode & 0o777, 0o700, "settings directory must be 0700");
        }
        // Legacy bare file still loads through the envelope path.
        std::fs::write(&path, "{\"mode\":\"local\"}\n").unwrap();
        let legacy = load_desktop_settings(&path).unwrap();
        assert_eq!(legacy.connection, SavedConfig::Local);
        assert_eq!(legacy.prefs, DesktopPrefs::default());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn desktop_settings_failed_write_keeps_previous_file() {
        const CHILD_PATH: &str = "NOD_TEST_SETTINGS_WRITE_LIMIT_PATH";
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let large_settings = DesktopSettings::from_saved(SavedConfig::Remote {
                url: "https://nod.example.com".to_string(),
                token: "A".repeat(16 * 1024),
            });
            let result = save_desktop_settings(Path::new(&path), &large_settings);
            assert!(matches!(result, Err(ConfigError::Io(_))), "{result:?}");
            return;
        }

        let dir = std::env::temp_dir().join(format!("nod-settings-{}", uuid::Uuid::new_v4()));
        let path = dir.join("config.json");
        let previous = DesktopSettings::from_saved(SavedConfig::Local);
        save_desktop_settings(&path, &previous).unwrap();
        let before = std::fs::read(&path).unwrap();

        // Let the child hit a real short write and EFBIG in either file.
        // Ignoring SIGXFSZ lets it handle the error and clean up normally.
        let child = std::process::Command::new("/bin/bash")
            .args(["-ec", "ulimit -f 1; trap '' XFSZ; exec \"$@\"", "bash"])
            .arg(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ui::tests::desktop_settings_failed_write_keeps_previous_file",
                "--nocapture",
            ])
            .env(CHILD_PATH, &path)
            .output()
            .unwrap();
        let after = std::fs::read(&path).unwrap();
        let loaded = load_desktop_settings(&path);
        let entries = std::fs::read_dir(&dir).unwrap().count();
        std::fs::remove_dir_all(&dir).unwrap();

        assert!(child.status.success(), "{child:?}");
        assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
        assert!(
            before == after,
            "previous settings changed after a failed write"
        );
        assert_eq!(loaded.unwrap(), previous);
        assert_eq!(entries, 1, "failed write left a temporary file");
    }

    #[gpui::test]
    fn first_run_build_activates_setup_and_holds_launch(cx: &mut TestAppContext) {
        let view = cx.new(|cx| {
            ChatView::build(
                None,
                ModeChoice::Local,
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(None)),
                AppState::new(),
                false,
                DesktopPrefs::default(),
                true,
                None,
                PathBuf::from("config.json"),
                cx,
            )
        });
        view.read_with(cx, |view, _| {
            assert!(view.setup.is_active(), "first run shows the setup panel");
            assert!(!view.launching, "launch is held until setup continues");
        });
        // Continuing the local branch enters Preparing and
        // starts the (single-flight) launch attempt.
        view.update(cx, |view, cx| view.setup_continue(cx));
        view.read_with(cx, |view, _| {
            assert!(matches!(
                view.setup.step,
                crate::state::SetupStep::Preparing
            ));
            assert!(view.launching);
        });
    }

    #[gpui::test]
    fn mutate_prefs_persists_settings_file(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let unique = format!(
            "nod-desktop-prefs-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let config_path = std::env::temp_dir()
            .join(unique)
            .join("nod-desktop")
            .join("config.json");
        let view = cx.new(|cx| {
            ChatView::build(
                Some(test_client()),
                ModeChoice::Local,
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(None)),
                ready_state(vec![]),
                false,
                DesktopPrefs::default(),
                false,
                None,
                config_path.clone(),
                cx,
            )
        });
        view.update(cx, |view, cx| view.toggle_notifications(cx));
        let loaded = load_desktop_settings(&config_path).unwrap();
        assert!(!loaded.prefs.notifications, "toggle persisted: {loaded:?}");
        assert_eq!(loaded.connection, SavedConfig::Local);
        let _ = std::fs::remove_dir_all(config_path.parent().unwrap().parent().unwrap());
    }

    #[gpui::test]
    fn instance_request_applies_settings_and_scroll_anchor(cx: &mut TestAppContext) {
        let view =
            cx.new(|cx| ChatView::with_initial_state(test_client(), ready_state(vec![]), cx));
        let target = uuid::Uuid::new_v4();
        view.update(cx, |view, _cx| {
            view.apply_instance_request(serde_json::json!({
                "path": format!("nod://open/prepared/{target}"),
                "quit": false,
                "background": false,
            }));
        });
        view.read_with(cx, |view, _| {
            assert_eq!(view.state.scroll_target(), Some(target));
        });
        view.update(cx, |view, _cx| {
            view.apply_instance_request(serde_json::json!({
                "path": "nod://open/settings/general",
                "quit": false,
                "background": false,
            }));
        });
        view.read_with(cx, |view, _| {
            assert!(view.show_settings);
        });
    }
}
