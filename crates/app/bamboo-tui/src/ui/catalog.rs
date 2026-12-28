//! Common list chrome. Each panel still owns its empty/error policy, detail
//! area, and any special rows (such as the selected session's loop status).
use ratatui::{
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::Paragraph,
    Frame,
};

use crate::text::truncate_cells;
use crate::{
    app::App,
    keymap::{ActionContext, ActionId},
    theme::colors,
};

/// Render a full-panel status, giving the first load precedence over an error.
pub(super) fn render_status(
    f: &mut Frame,
    area: Rect,
    initial_load: bool,
    message: &'static str,
    error: Option<&str>,
) -> bool {
    let status = if initial_load {
        Paragraph::new(message).style(Style::default().fg(colors::inactive()))
    } else if let Some(error) = error {
        Paragraph::new(format!("Error: {error}")).style(Style::default().fg(colors::error()))
    } else {
        return false;
    };
    f.render_widget(status, area);
    true
}

pub(super) fn action_header(
    app: &App,
    context: ActionContext,
    title: &'static str,
    actions: &[(ActionId, &str)],
) -> Line<'static> {
    let mut spans = vec![Span::styled(
        title,
        Style::default()
            .fg(colors::brand())
            .add_modifier(Modifier::BOLD),
    )];
    for (index, &(action, label)) in actions.iter().enumerate() {
        spans.push(Span::raw(if index == 0 { "   " } else { "  " }));
        spans.push(Span::styled(
            format!("[{}] {label}", app.key_hint(context, action)),
            Style::default().fg(colors::inactive()),
        ));
    }
    Line::from(spans)
}

pub(super) fn columns(area: Rect, text: &str) -> Line<'static> {
    Line::from(Span::styled(
        truncate_cells(text, usize::from(area.width)),
        Style::default().fg(colors::subtle()),
    ))
}

/// Select the contiguous list window that keeps `selected` visible.
///
/// Lists use this after reserving one line for their column header. Keeping the
/// selected item at the bottom while moving forward is predictable and leaves
/// the maximum amount of preceding context at compact terminal heights.
pub(super) fn visible_window(
    item_count: usize,
    selected: usize,
    capacity: usize,
) -> std::ops::Range<usize> {
    if item_count == 0 || capacity == 0 {
        return 0..0;
    }
    let selected = selected.min(item_count - 1);
    let capacity = capacity.min(item_count);
    let start = selected
        .saturating_add(1)
        .saturating_sub(capacity)
        .min(item_count - capacity);
    start..start + capacity
}

/// Reserve a row for column names and keep the selection visible after a resize.
pub(super) fn list<T>(
    area: Rect,
    columns: Line<'static>,
    items: &[T],
    selected: usize,
    empty: Option<&'static str>,
    row: impl Fn(&T, bool, u16) -> Line<'static>,
) -> Paragraph<'static> {
    let selected = selected.min(items.len().saturating_sub(1));
    let capacity = usize::from(area.height.saturating_sub(1));
    let visible = visible_window(items.len(), selected, capacity);
    let mut lines = vec![columns];
    for index in visible {
        lines.push(row(&items[index], index == selected, area.width));
    }
    if items.is_empty() {
        if let Some(message) = empty {
            lines.push(Line::from(Span::styled(
                message,
                Style::default().fg(colors::inactive()),
            )));
        }
    }
    Paragraph::new(lines)
}
