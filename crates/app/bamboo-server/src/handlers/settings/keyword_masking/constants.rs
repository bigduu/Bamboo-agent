pub(super) const MAX_ENTRIES: usize = 100;
pub(super) const MAX_PATTERN_LENGTH: usize = 500;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_max_entries_value() {
        assert_eq!(MAX_ENTRIES, 100);
    }

    #[test]
    fn test_max_pattern_length_value() {
        assert_eq!(MAX_PATTERN_LENGTH, 500);
    }
}
