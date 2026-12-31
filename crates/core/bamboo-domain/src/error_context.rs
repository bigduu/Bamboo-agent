//! Preserve the operation and the original display message at string-based error boundaries.

use std::fmt::Display;

/// Format only failures, retaining the error variant selected by the caller.
/// For typed errors with a source chain use the type's own conversion instead.
pub trait ResultContext<T>: Sized {
    /// Replace only the error with the unadorned display text.
    fn stringify_err(self) -> Result<T, String>;

    fn map_err_text<E>(self, wrap: impl FnOnce(String) -> E) -> Result<T, E> {
        self.stringify_err().map_err(wrap)
    }

    fn error_context(self, operation: &str) -> Result<T, String>;

    fn map_err_context<E>(self, operation: &str, wrap: impl FnOnce(String) -> E) -> Result<T, E> {
        self.error_context(operation).map_err(wrap)
    }
}

impl<T, E: Display> ResultContext<T> for Result<T, E> {
    fn stringify_err(self) -> Result<T, String> {
        self.map_err(|error| error.to_string())
    }

    fn error_context(self, operation: &str) -> Result<T, String> {
        self.map_err(|error| format!("{operation}: {error}"))
    }
}

#[cfg(test)]
mod tests {
    use super::ResultContext;
    #[test]
    fn plain_error_text_has_no_added_prefix_or_trimming() {
        let success: Result<_, &str> = Ok(42);
        assert_eq!(
            success.map_err_text(|_| -> String { panic!("success") }),
            Ok(42)
        );
        for text in ["", "  ", "field: detail", " 错误\n "] {
            let failure = Err::<(), _>(std::io::Error::other(text));
            assert_eq!(failure.map_err_text(Some), Err(Some(text.to_string())));
        }
    }

    #[test]
    fn preserves_success_and_wraps_only_the_reported_error() {
        let success: Result<_, &str> = Ok(42);
        assert_eq!(
            success.map_err_context("read", |_| -> String { panic!("success") }),
            Ok(42)
        );
        assert_eq!(
            Err::<(), _>("a:b").error_context("读取"),
            Err("读取: a:b".to_owned())
        );
        let source = Err::<(), _>("missing");
        assert_eq!(
            source.map_err_context("load", Some),
            Err(Some("load: missing".to_owned()))
        );
    }
}
