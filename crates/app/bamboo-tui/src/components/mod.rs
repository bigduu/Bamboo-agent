// Components module - shared UI components.
pub mod markdown;
pub(crate) mod session_rows;

/// Activate only after releasing on the same logical target. Looking up the
/// target twice lets a redraw, reorder, or drag cancel a stale press.
pub(crate) fn left_click<T: PartialEq>(
    kind: crossterm::event::MouseEventKind,
    pressed: &mut Option<T>,
    at_pointer: impl FnOnce() -> Option<T>,
) -> Option<T> {
    use crossterm::event::{MouseButton, MouseEventKind};
    match kind {
        MouseEventKind::Down(MouseButton::Left) => *pressed = at_pointer(),
        MouseEventKind::Up(MouseButton::Left) => {
            let released = at_pointer();
            return pressed
                .take()
                .filter(|target| released.as_ref() == Some(target));
        }
        _ => *pressed = None,
    }
    None
}
