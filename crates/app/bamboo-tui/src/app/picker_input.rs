//! Shared filter edits and selection rules for the terminal pickers.
use crate::keymap::{text_character, ActionId};
use crossterm::event::KeyEvent;

#[derive(Clone, Copy)]
pub(super) enum FilterEdit {
    Clear,
    Backspace,
    Insert(char),
}

impl FilterEdit {
    pub(super) fn from_key(action: Option<ActionId>, key: KeyEvent) -> Option<Self> {
        match action {
            Some(ActionId::ClearInput) => Some(Self::Clear),
            Some(ActionId::Backspace) => Some(Self::Backspace),
            None => text_character(key).map(Self::Insert),
            Some(_) => None,
        }
    }

    pub(super) fn apply(self, input: &mut String) {
        match self {
            Self::Clear => input.clear(),
            Self::Backspace => {
                input.pop();
            }
            Self::Insert(ch) => input.push(ch),
        }
    }
}

/// A navigation command still clears an option error at the list boundary.
/// Sessions use different rules because the last row can request another page.
pub(super) fn picker_selection(
    action: Option<ActionId>,
    current: usize,
    len: usize,
    page: usize,
) -> Option<usize> {
    let last = len.saturating_sub(1);
    Some(match action? {
        ActionId::NavigateUp => current.saturating_sub(1),
        ActionId::NavigateDown if current + 1 < len => current + 1,
        ActionId::NavigateDown => current,
        ActionId::PageUp => current.saturating_sub(page),
        ActionId::PageDown => current.saturating_add(page).min(last),
        ActionId::JumpFirst => 0,
        ActionId::JumpLast => last,
        _ => return None,
    })
}

pub(super) fn navigation_delta(action: Option<ActionId>, page: isize) -> Option<isize> {
    match action? {
        ActionId::NavigateUp => Some(-1),
        ActionId::NavigateDown => Some(1),
        ActionId::PageUp => Some(-page),
        ActionId::PageDown => Some(page),
        _ => None,
    }
}
