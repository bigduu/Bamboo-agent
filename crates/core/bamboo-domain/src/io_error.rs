//! Construct categorized I/O failures without erasing their typed cause.
//! In particular, session writers must be able to downcast authority conflicts.

use std::io::{Error, ErrorKind};

type Cause = Box<dyn std::error::Error + Send + Sync>;

pub fn invalid_input(cause: impl Into<Cause>) -> Error {
    Error::new(ErrorKind::InvalidInput, cause)
}

pub fn would_block(cause: impl Into<Cause>) -> Error {
    Error::new(ErrorKind::WouldBlock, cause)
}

pub fn invalid_data(cause: impl Into<Cause>) -> Error {
    Error::new(ErrorKind::InvalidData, cause)
}

pub fn not_found(cause: impl Into<Cause>) -> Error {
    Error::new(ErrorKind::NotFound, cause)
}

pub fn unsupported(cause: impl Into<Cause>) -> Error {
    Error::new(ErrorKind::Unsupported, cause)
}

pub fn permission_denied(cause: impl Into<Cause>) -> Error {
    Error::new(ErrorKind::PermissionDenied, cause)
}

pub fn already_exists(cause: impl Into<Cause>) -> Error {
    Error::new(ErrorKind::AlreadyExists, cause)
}

pub fn timed_out(cause: impl Into<Cause>) -> Error {
    Error::new(ErrorKind::TimedOut, cause)
}

/// Missing files are optional only where the caller explicitly opts in.
/// Preserve all other errors, including their OS codes and typed causes.
pub fn optional_io<T>(result: std::io::Result<T>) -> std::io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SessionAuthorityConflict;

    #[test]
    fn only_not_found_is_absent() {
        assert_eq!(optional_io(Ok(false)).unwrap(), Some(false));
        assert!(optional_io::<()>(Err(not_found("removed")))
            .unwrap()
            .is_none());
        let denied = optional_io::<()>(Err(Error::from(ErrorKind::PermissionDenied))).unwrap_err();
        assert_eq!(denied.kind(), ErrorKind::PermissionDenied);
        let conflict = SessionAuthorityConflict("changed".into());
        let wrapped = optional_io::<()>(Err(would_block(conflict))).unwrap_err();
        assert!(SessionAuthorityConflict::is_cause_of(&wrapped));
        let original = Error::from_raw_os_error(13);
        assert_eq!(
            optional_io::<()>(Err(original)).unwrap_err().raw_os_error(),
            Some(13)
        );
    }

    #[test]
    fn retains_the_typed_error_under_each_kind() {
        let cause = || SessionAuthorityConflict("changed".into());
        for (err, kind) in [
            (invalid_input(cause()), ErrorKind::InvalidInput),
            (would_block(cause()), ErrorKind::WouldBlock),
            (invalid_data(cause()), ErrorKind::InvalidData),
            (not_found(cause()), ErrorKind::NotFound),
            (unsupported(cause()), ErrorKind::Unsupported),
            (permission_denied(cause()), ErrorKind::PermissionDenied),
            (already_exists(cause()), ErrorKind::AlreadyExists),
            (timed_out(cause()), ErrorKind::TimedOut),
        ] {
            assert_eq!(err.kind(), kind);
            assert!(SessionAuthorityConflict::is_cause_of(&err));
            assert_eq!(err.to_string(), cause().to_string());
        }
        assert!(!SessionAuthorityConflict::is_cause_of(&would_block(
            "changed"
        )));
    }
}
