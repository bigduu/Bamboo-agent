//! Bound compact JSON on the wire. Size-only checks never allocate a payload buffer.

use serde::Serialize;
use std::io;

struct Budget<'a> {
    remaining: usize,
    output: Option<&'a mut Vec<u8>>,
}
impl io::Write for Budget<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("JSON byte limit exceeded"))?;
        if let Some(out) = &mut self.output {
            out.extend_from_slice(bytes);
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Return the whole compact payload or an error. Never publish a partial buffer.
pub fn encode(value: &(impl Serialize + ?Sized), limit: usize) -> serde_json::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    serde_json::to_writer(
        Budget {
            remaining: limit,
            output: Some(&mut bytes),
        },
        value,
    )?;
    Ok(bytes)
}

/// Count encoded bytes, stopping as soon as the inclusive limit is exceeded.
pub fn measure_up_to(value: &(impl Serialize + ?Sized), limit: usize) -> serde_json::Result<usize> {
    let mut budget = Budget {
        remaining: limit,
        output: None,
    };
    serde_json::to_writer(&mut budget, value)?;
    Ok(limit - budget.remaining)
}

/// Use when the exact byte count or a distinct serialization error is needed.
pub fn measure(value: &(impl Serialize + ?Sized)) -> serde_json::Result<usize> {
    measure_up_to(value, usize::MAX)
}

/// Reject both oversized values and serialization failures.
pub fn fits(value: &(impl Serialize + ?Sized), limit: usize) -> bool {
    measure_up_to(value, limit).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exhausted_budget_rejects_every_extra_byte_without_extending_output() {
        use std::io::Write;
        let mut output = Vec::new();
        let limit = 4 * 1024 * 1024;
        let mut budget = Budget {
            remaining: limit,
            output: Some(&mut output),
        };
        budget.write_all(&vec![b'x'; limit]).unwrap();
        assert!(budget.write_all(b"x").is_err());
        // Subtraction from the remaining capacity cannot wrap a used-byte counter.
        assert_eq!(budget.remaining, 0);
        assert!(budget.write_all(b"x").is_err());
        assert_eq!(output.len(), limit);
    }

    #[test]
    fn compact_limit_counts_wire_bytes_and_rejects_unencodable_keys() {
        let values = [
            serde_json::Value::Null,
            serde_json::json!({"line":"a\n\u{0}中😀\"\\","nested":[false,4.5,{}]}),
        ];
        for value in &values {
            let len = serde_json::to_vec(value).unwrap().len();
            assert_eq!(measure(value).unwrap(), len);
            assert_eq!(measure_up_to(value, len).unwrap(), len);
            assert!(!fits(value, len - 1));
            assert!(encode(value, len - 1).unwrap_err().is_io());
            assert_eq!(
                encode(value, len).unwrap(),
                serde_json::to_vec(value).unwrap()
            );
            assert!(fits(value, len + 1));
        }
        let invalid = std::collections::BTreeMap::from([((0, 1), false)]);
        assert!(measure(&invalid).is_err());
        assert!(!encode(&invalid, usize::MAX).unwrap_err().is_io());
        assert!(!fits(&invalid, usize::MAX));
    }
}
