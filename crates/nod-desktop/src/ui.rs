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
    ShapedLine, SharedString, Style, Subscription, Task, TextRun, UTF16Selection, UnderlineStyle,
    Window, WindowBounds, WindowOptions, actions, div, fill, hsla, point, prelude::*, px, relative,
    rgb, rgba, size,
};
use gpui_platform::application;

use crate::client::{
    ApprovalAnswer, ApprovalState, ApprovalView, Auth, ClientError, MessageRole, NodClient,
    StateResponse,
};
use crate::launch::{PgProcess, ServerProcess};
use crate::state::{
    AppState, AppStatus, ConfigError, ModeChoice, ModeEnv, Platform, RemoteConnection, SavedConfig,
    approval_approve_label, approval_decline_label, approval_is_destructive, default_config_path,
    parse_saved_config, resolve_mode, saved_config_to_json,
};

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
                        thickness: px(1.0),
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
                        size(px(2.), bounds.bottom() - bounds.top()),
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
            .line_height(px(22.))
            .text_size(px(15.))
            .child(
                div()
                    .h(px(38.))
                    .w_full()
                    .px(px(12.))
                    .py(px(8.))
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
    launching: bool,
    loading_older: bool,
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
            cx,
        )
    }

    fn build(
        client: Option<NodClient>,
        mode: ModeChoice,
        server_slot: Arc<Mutex<Option<ServerProcess>>>,
        pg_slot: Arc<Mutex<Option<PgProcess>>>,
        state: AppState,
        start_background: bool,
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
        let needs_local_launch = matches!(mode, ModeChoice::Local) && client.is_none();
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
            launching: false,
            loading_older: false,
        };
        if start_background {
            if needs_local_launch {
                view.launch_local(cx);
            } else {
                view.refresh_all(cx);
            }
            view.start_events_task(cx);
            let poll_task = cx.spawn(async move |this, cx| {
                loop {
                    cx.background_executor().timer(POLL_INTERVAL).await;
                    if this.update(cx, |view, cx| view.refresh_state(cx)).is_err() {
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

    fn apply_boot(&mut self, outcome: BootOutcome) {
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
            Ok(state) => self.state.apply_state(state),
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
                        view.client = Some(launched.client);
                        view.mode = ModeChoice::Local;
                        view._events_task = None;
                        view.state.begin_connect();
                        view.refresh_all(cx);
                        view.start_events_task(cx);
                    }
                    Err(e) => {
                        eprintln!("nod-desktop: local server failed to start: {e}");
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
            let seed = resolve_seed();
            self.mode = seed.mode.clone();
            if seed.state.is_starting_server() {
                self.state.begin_start();
                self.launch_local(cx);
                return;
            }
            match seed.client {
                Some(client) => {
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
                view.refreshing = false;
                view.apply_boot(outcome);
                cx.notify();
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
        let Some((text, client_message_id)) = self.state.take_draft_for_send() else {
            return;
        };
        let Some(client) = self.client.clone() else {
            return;
        };
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(
                    async move { handle.block_on(client.send_message(&text, client_message_id)) },
                )
                .await;
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok(_outcome) => {
                        view.state.mark_sent(client_message_id);
                        view.input.update(cx, |input, cx| input.clear(cx));
                        view.refresh_state(cx);
                    }
                    Err(e) => view.state.mark_send_failed(e.to_string()),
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
        let Some(cursor) = self.state.older_cursor().map(|s| s.to_string()) else {
            return;
        };
        let Some(client) = self.client.clone() else {
            return;
        };
        self.loading_older = true;
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { handle.block_on(client.fetch_older_messages(&cursor)) })
                .await;
            let _ = this.update(cx, |view, cx| {
                view.loading_older = false;
                match result {
                    Ok(page) => view.state.apply_older_page(page),
                    Err(e) => view.state.record_error(e.to_string()),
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
        let handle = self.handle();
        let probe_client = client.clone();
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { handle.block_on(probe_client.fetch_session()) })
                .await;
            let _ = this.update(cx, |view, cx| {
                match result {
                    Ok(session) => match save_saved_config(&saved_config_path(), &saved) {
                        Ok(()) => {
                            view.stop_local_processes();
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
        if let Err(e) = save_saved_config(&saved_config_path(), &SavedConfig::Local) {
            self.state.record_error(e.to_string());
            cx.notify();
            return;
        }
        self.stop_local_processes();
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

    /// State-only refetch (poll tick and post-send confirmation).
    fn refresh_state(&mut self, cx: &mut Context<Self>) {
        if self.refreshing {
            return;
        }
        let Some(client) = self.client.clone() else {
            return;
        };
        self.refreshing = true;
        let handle = self.handle();
        cx.spawn(async move |this, cx| {
            let result = cx
                .background_executor()
                .spawn(async move { handle.block_on(client.fetch_state()) })
                .await;
            let _ = this.update(cx, |view, cx| {
                view.refreshing = false;
                match result {
                    Ok(state) => view.state.apply_state(state),
                    Err(e) => {
                        if view.state.is_ready() {
                            view.state.record_error(e.to_string());
                        } else {
                            view.state.fail(e.to_string());
                        }
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }
}

impl Render for ChatView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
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

        let stop_button = if self.state.is_sending() {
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

        let titlebar = div()
            .h(px(48.))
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
                    .child(stop_button),
            );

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
        let sidebar = div()
            .w(px(232.))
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
                                card = card.child(
                                    div()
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
                                        )
                                        .child(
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
                                        ),
                                );
                            }
                        }
                        if let Some(body) = &approval.body {
                            card = card.child(body.clone());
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
                        card
                    }
                    None => div(),
                };
                div()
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
                    .child(div().text_color(rgb(TEXT_PRIMARY)).child(msg.text.clone()))
                    .child(approval_div)
            }));

        let send_label = if self.state.is_sending() {
            "Sending…"
        } else {
            "Send"
        };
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
                div()
                    .id("send-button")
                    .h(px(38.))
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

        let main_column = div()
            .flex_1()
            .flex()
            .flex_col()
            .child(messages)
            .child(compose);

        div()
            .size_full()
            .flex()
            .flex_col()
            .bg(rgb(BG_APP))
            .text_color(rgb(TEXT_PRIMARY))
            .child(titlebar)
            .child(banner)
            .child(
                div()
                    .flex_1()
                    .flex()
                    .flex_row()
                    .child(sidebar)
                    .child(main_column),
            )
    }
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
        cx.bind_keys([KeyBinding::new("cmd-q", Quit, None)]);

        let bounds = Bounds::centered(None, size(px(1100.), px(720.)), cx);
        cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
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
                        cx,
                    )
                });
                let input_handle = view.read(cx).input.read(cx).focus_handle.clone();
                window.focus(&input_handle, cx);
                view
            },
        )
        .detach_and_log_err(cx);
        cx.activate(true);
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
/// (surfaced in the window, never silently ignored).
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
/// `save_remote_connection`).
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
    }
}

/// Resolves mode + client for this launch. Never fails: config and
/// client-construction errors become an `Error`-seeded window whose
/// Retry re-resolves (the file may have been fixed meanwhile).
/// Local mode seeds `StartingServer` with no client; the view's
/// launch task spawns the bundled server (see `launch_local`).
fn resolve_seed() -> RunSeed {
    let server = Arc::new(Mutex::new(None));
    let pg = Arc::new(Mutex::new(None));
    let path = saved_config_path();
    let saved = match load_saved_config(&path) {
        Ok(saved) => saved,
        Err(e) => {
            return error_seed(
                server,
                pg,
                ModeChoice::Local,
                format!("{e} (config file: {})", path.display()),
            );
        }
    };
    let env = ModeEnv {
        mode: env_value("NOD_DESKTOP_MODE"),
        url: env_value("NOD_DESKTOP_URL"),
        token: env_value("NOD_DESKTOP_TOKEN"),
    };
    let mode = match resolve_mode(&env, saved.as_ref()) {
        Ok(mode) => mode,
        Err(e) => return error_seed(server, pg, ModeChoice::Local, e.to_string()),
    };
    match &mode {
        ModeChoice::Local => {
            let mut state = AppState::new();
            state.begin_start();
            RunSeed {
                client: None,
                mode,
                server,
                pg,
                state,
                start_background: true,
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
pub fn run_from_env() {
    run(resolve_seed());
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
            turn_id: None,
            created_at: "2026-12-10T12:00:00Z".to_string(),
            approval: None,
        }
    }

    fn ready_state(messages: Vec<MessageView>) -> AppState {
        let mut state = AppState::new();
        state.apply_session(crate::client::Session {
            theme: "system".to_string(),
            onboarding_completed: true,
        });
        state.apply_configuration(Configuration {
            llm_ready: true,
            ..Configuration::default()
        });
        state.apply_state(StateResponse {
            thread_id: uuid::Uuid::new_v4(),
            messages,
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

    #[gpui::test]
    fn send_button_path_preserves_draft_on_failure(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let view =
            cx.new(|cx| ChatView::with_initial_state(test_client(), ready_state(vec![]), cx));
        let input = view.read_with(cx, |view, _| view.input.clone());
        input.update(cx, |input, cx| input.set_content("retry me", cx));
        view.update(cx, |view, cx| view.send_draft(cx));
        cx.run_until_parked();
        view.read_with(cx, |view, cx| {
            assert_eq!(view.state.draft(), "retry me");
            let content = view.input.read(cx).content_string();
            assert_eq!(content, "retry me", "input keeps text for retry");
        });
    }

    #[test]
    fn banner_and_status_follow_state() {
        let mut state = AppState::new();
        state.apply_session(crate::client::Session {
            theme: "system".to_string(),
            onboarding_completed: false,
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
}
