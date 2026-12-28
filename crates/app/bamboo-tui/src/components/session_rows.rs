use std::cell::RefCell;

use crossterm::event::MouseEvent;
use ratatui::layout::{Position, Rect};

/// Session identity is stable even when a live update reorders visible rows.
#[derive(Debug, Default)]
pub(crate) struct SessionRows {
    hitboxes: RefCell<Vec<(Rect, String)>>,
    pressed: Option<String>,
}

impl SessionRows {
    pub(crate) fn render(&self, area: Rect, rows: Vec<(usize, String)>) {
        let mut hitboxes = self.hitboxes.borrow_mut();
        hitboxes.clear();
        hitboxes.extend(rows.into_iter().filter_map(|(offset, id)| {
            let offset = u16::try_from(offset).ok()?;
            (offset < area.height).then(|| (Rect::new(area.x, area.y + offset, area.width, 1), id))
        }));
    }

    pub(crate) fn handle_mouse(&mut self, mouse: MouseEvent) -> Option<String> {
        super::left_click(mouse.kind, &mut self.pressed, || {
            let position = Position::new(mouse.column, mouse.row);
            self.hitboxes
                .borrow()
                .iter()
                .find(|(area, _)| area.contains(position))
                .map(|(_, id)| id.clone())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::SessionRows;
    use crossterm::event::{KeyModifiers, MouseButton::Left, MouseEvent, MouseEventKind::*};
    use ratatui::layout::Rect;

    #[test]
    fn a_click_follows_the_session_id_across_a_redraw_and_is_consumed_once() {
        let mut rows = SessionRows::default();
        let draw = |rows: &SessionRows, ids: [&str; 2]| {
            rows.render(
                Rect::new(4, 6, 12, 2),
                ids.into_iter()
                    .enumerate()
                    .map(|(i, id)| (i, id.to_owned()))
                    .collect(),
            );
        };
        let event = |kind, row| MouseEvent {
            kind,
            row,
            column: 4,
            modifiers: KeyModifiers::NONE,
        };
        for (release, expected) in [(6, None), (7, Some("a"))] {
            draw(&rows, ["a", "b"]);
            assert_eq!(rows.handle_mouse(event(Down(Left), 6)), None);
            draw(&rows, ["b", "a"]);
            assert_eq!(
                rows.handle_mouse(event(Up(Left), release)).as_deref(),
                expected
            );
            assert_eq!(rows.handle_mouse(event(Up(Left), 7)), None);
        }
        rows.handle_mouse(event(Down(Left), 7));
        rows.handle_mouse(event(Drag(Left), 7));
        assert_eq!(rows.handle_mouse(event(Up(Left), 7)), None);
    }
}
