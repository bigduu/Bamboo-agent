//! Scenario-specific compression strategies.

pub(crate) mod bash_build;
pub(crate) mod bash_generic;
pub(crate) mod bash_git;
pub(crate) mod bash_package;
pub(crate) mod bash_test;
pub(crate) mod grep_results;
pub(crate) mod read_code;
pub(crate) mod web_fetch;

use super::CompressionResult;

fn rebuild_json(
    original: &serde_json::Value,
    new_stdout: &str,
    new_stderr: &str,
) -> CompressionResult {
    let mut obj = original.clone();
    if let Some(map) = obj.as_object_mut() {
        map.insert(
            "stdout".to_string(),
            serde_json::Value::String(new_stdout.to_string()),
        );
        map.insert(
            "stderr".to_string(),
            serde_json::Value::String(new_stderr.to_string()),
        );
    }

    let compressed = serde_json::to_string(&obj).unwrap_or_else(|_| new_stdout.to_string());

    CompressionResult {
        compressed,
        was_compressed: true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::runner::tool_execution::output_compressor::{
        CompressionResult, CompressionTier,
    };

    pub(super) fn make_bash_json(cmd: &str, stdout: &str, stderr: &str, exit_code: i64) -> String {
        serde_json::json!({
            "command": cmd, "stdout": stdout, "stderr": stderr, "exit_code": exit_code,
            "timed_out": false, "stdout_truncated": false, "stderr_truncated": false,
        })
        .to_string()
    }

    type Compress = fn(&str, CompressionTier) -> CompressionResult;

    fn assert_unchanged(name: &str, compress: Compress, input: &str) {
        let result = compress(input, CompressionTier::Standard);
        assert!(!result.was_compressed, "{name} at {} bytes", input.len());
        assert_eq!(result.compressed, input, "{name}");
    }

    #[test]
    fn bash_compression_starts_at_1500_bytes() {
        for (cmd, compress, stdout) in [
            ("ls", bash_generic::compress as Compress, "start\n\n\n\nend\n"),
            ("git status", bash_git::compress, "On branch main\nnothing to commit, working tree clean\n"),
            ("npm install", bash_package::compress, "added 100 packages in 5s\n"),
            ("cargo check", bash_build::compress, "   Compiling foo v0.1.0\n"),
            ("cargo test", bash_test::compress, "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n"),
        ] {
            assert_unchanged(cmd, compress, &make_bash_json(cmd, "", "", 0));
            // Trailing JSON whitespace varies the byte length without changing the payload.
            let mut input = make_bash_json(cmd, stdout, "", 0);
            input.push_str(&" ".repeat(1499 - input.len()));
            assert_unchanged(cmd, compress, &input);
            input.push(' ');
            assert!(compress(&input, CompressionTier::Standard).was_compressed, "{cmd}");
        }
    }

    #[test]
    fn text_compression_starts_at_scenario_byte_limit() {
        for (name, compress, limit) in [
            ("grep", grep_results::compress as Compress, 4000),
            ("read", read_code::compress, 8000),
            ("web", web_fetch::compress, 6000),
        ] {
            assert_unchanged(name, compress, "");
            let mut input = String::from("src/main.rs:42:示例\n");
            input.push_str(&"\n".repeat(limit - input.len() - 1));
            assert_unchanged(name, compress, &input);
            input.push('\n');
            assert!(
                compress(&input, CompressionTier::Standard).was_compressed,
                "{name}"
            );
        }
    }

    #[test]
    fn line_caps_retain_the_full_allowance_and_both_ends() {
        let input: String = (0..600)
            .map(|i| {
                format!(
                    "file_{i}.rs:1:fn example_{i}() {{}} // source code from the documentation\n"
                )
            })
            .collect();
        for (compress, limit) in [
            (grep_results::compress as Compress, 200),
            (web_fetch::compress, 300),
            (read_code::compress, 400),
        ] {
            let result = compress(&input, CompressionTier::Standard);
            assert!(result.was_compressed);
            let text = result.compressed;
            assert_eq!(text.matches("file_").count(), limit);
            assert!(text.starts_with("file_0.rs:"));
            assert!(text.lines().last().unwrap().starts_with("file_599.rs:"));
            assert!(text.contains(&format!("{} lines omitted", 600 - limit)));
            assert!(text.lines().count() <= limit + 5);
        }
    }
}
