//! Common browser input shapes for approval and execution. Viewport limits
//! and the final command or permission resource belong to each caller.

use serde_json::Value;

pub fn valid_handle(value: &str) -> bool {
    value.len() == 24
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub enum PointerTarget<'a> {
    HoverSelector,
    HoverPoint,
    DragSelectors,
    DragPoints(&'a str),
}

impl<'a> PointerTarget<'a> {
    /// Reject mixed targets before reading any coordinates or selector values.
    /// A null hover selector is absent. Explicit null coordinate fields still
    /// conflict with selector targets.
    pub fn classify(
        action: &str,
        args: &'a Value,
        invalid_button: &'static str,
    ) -> Result<Self, &'static str> {
        const INVALID: &str = "browser pointer target is ambiguous or incomplete";
        let present = |keys: &[&str]| keys.iter().any(|key| args.get(*key).is_some());
        if args.get("target").is_some_and(|v| !v.is_null()) {
            return Err(INVALID);
        }
        match action {
            "hover"
                if !present(&[
                    "button",
                    "source_selector",
                    "target_selector",
                    "to_x",
                    "to_y",
                ]) =>
            {
                if args.get("selector").is_none_or(Value::is_null) {
                    Ok(Self::HoverPoint)
                } else if present(&["x", "y"]) {
                    Err(INVALID)
                } else {
                    Ok(Self::HoverSelector)
                }
            }
            "drag" if args.get("selector").is_none() => {
                let button = match args.get("button") {
                    None => "left",
                    Some(v) => v
                        .as_str()
                        .filter(|b| matches!(*b, "left" | "right" | "middle"))
                        .ok_or(invalid_button)?,
                };
                if !present(&["source_selector", "target_selector"]) {
                    Ok(Self::DragPoints(button))
                } else if button != "left" || present(&["x", "y", "to_x", "to_y"]) {
                    Err(INVALID)
                } else {
                    Ok(Self::DragSelectors)
                }
            }
            _ => Err(INVALID),
        }
    }
}

/// Borrowed values used for the permission identity and the display label.
pub struct SemanticTarget<'a> {
    pub kind: &'a str,
    pub role: Option<&'a str>,
    pub name: Option<&'a str>,
    pub value: Option<&'a str>,
    pub frame: Option<&'a str>,
    pub exact: bool,
}

impl<'a> SemanticTarget<'a> {
    pub fn parse(target: &'a Value) -> Option<Self> {
        let object = target.as_object()?;
        let kind = object.get("kind")?.as_str()?;
        let string = |name: &str, maximum: usize| -> Option<Option<&'a str>> {
            match object.get(name) {
                None => Some(None),
                Some(value) => value
                    .as_str()
                    .filter(|value| {
                        !value.trim().is_empty() && value.encode_utf16().count() <= maximum
                    })
                    .map(Some),
            }
        };
        let frame = string("frame_selector", 512)?;
        let exact = match object.get("exact") {
            None => true,
            Some(value) => value.as_bool()?,
        };
        let (role, name, value, allowed): (_, _, _, &[&str]) = match kind {
            "role" => {
                let role = string("role", 64)??;
                if !role.bytes().all(|c| c.is_ascii_lowercase() || c == b'-') {
                    return None;
                }
                (
                    Some(role),
                    string("name", 256)?,
                    None,
                    &["kind", "role", "name", "exact", "frame_selector"],
                )
            }
            "label" | "text" => (
                None,
                None,
                Some(string("value", 256)??),
                &["kind", "value", "exact", "frame_selector"],
            ),
            _ => return None,
        };
        if object.keys().any(|key| !allowed.contains(&key.as_str())) {
            return None;
        }
        Some(Self {
            kind,
            role,
            name,
            value,
            frame,
            exact,
        })
    }
}
