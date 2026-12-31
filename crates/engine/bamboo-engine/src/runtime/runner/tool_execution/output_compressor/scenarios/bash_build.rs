//! Compression for build/lint output: `cargo check`, `cargo clippy`, `tsc`, `eslint`, etc.
//!
//! **Strategy:**
//! - Zero errors/warnings → short-circuit: `"✅ No errors"`
//! - Errors present → keep error/warning lines with context, drop notes/help/info noise
//! - Group by severity: errors first, then warnings

use super::filters;
use super::CompressionResult;
use std::collections::HashMap;

#[cfg(test)]
use super::bash::MIN_COMPRESS_LEN;
use super::bash::{self, BashOutput, Streams};

/// Max lines to keep after compression.
const MAX_COMPRESSED_LINES: usize = 150;

// ── Rust (cargo check / clippy) ──

regex_patterns! {
    /// Matches: `error[E0308]: mismatched types` or `warning: unused variable`
    RUST_DIAG_RE = r"(?m)^(error|warning)(?:\[E\d+\])?:\s+(.+)";

    /// Matches the location line: `  --> src/main.rs:42:5`
    RUST_LOCATION_RE = r"(?m)^\s+-->\s+(.+:\d+:\d+)";

    /// Matches: `error: could not compile` or `error: aborting due to`
    RUST_FATAL_RE = r"(?m)^error(?:\[E\d+\])?: (?:could not compile|aborting due to)";

    // ── TypeScript (tsc) ──

    /// Matches: `src/index.ts(42,5): error TS2304: Cannot find name 'foo'.`
    TSC_ERROR_RE = r"(?m)^(.+)\((\d+),(\d+)\):\s+(error)\s+(TS\d+):\s+(.+)";

    /// Matches: `Found N errors.` or `Found N errors in N files.`
    TSC_SUMMARY_RE = r"(?m)^Found (\d+) errors?";

    // ── ESLint ──

    /// Matches eslint problem lines: `  42:5  error  Missing semicolon  semi`
    ESLINT_PROBLEM_RE = r"(?m)^\s+(\d+):(\d+)\s+(error|warning)\s+(.+)";

    /// Matches eslint summary: `✖ 5 problems (3 errors, 2 warnings)`
    ESLINT_SUMMARY_RE = r"[✖✗]\s+(\d+) problems?\s+\((\d+) errors?,\s*(\d+) warnings?\)";

    // ── Maven ──

    /// Matches: `[INFO] BUILD SUCCESS` or `[INFO] BUILD FAILURE`
    MVN_BUILD_RESULT_RE = r"(?m)^\[INFO\]\s+BUILD (SUCCESS|FAILURE)";

    /// Matches Maven timing: `[INFO] Total time:  12.345 s`
    MVN_TIME_RE = r"(?m)^\[INFO\]\s+Total time:\s+(.+)";

    /// Matches: `[INFO] Downloading from central:` or `[INFO] Downloaded from`
    MVN_DOWNLOAD_RE = r"(?m)^\[INFO\]\s+(Downloading|Downloaded)\s+from\s+";

    /// Matches: `[ERROR] ...` lines
    MVN_ERROR_RE = r"(?m)^\[ERROR\]\s+(.+)";

    /// Matches: `[WARNING] ...` lines
    MVN_WARNING_RE = r"(?m)^\[WARNING\]\s+(.+)";

    /// Matches Maven module header:
    /// `[INFO] --- maven-compiler-plugin:3.11.0:compile (default-compile) @ my-module ---`
    /// or `[INFO] Building my-module 1.0.0`
    MVN_MODULE_RE = r"(?m)^\[INFO\]\s+(?:---|Building)\s+(.+)";

    /// Matches `[INFO] Compiling N source files` or `[INFO] Nothing to compile`
    MVN_COMPILE_RE = r"(?m)^\[INFO\]\s+(Compiling \d+ source files?|Nothing to compile)";

    // ── Gradle ──

    /// Matches: `BUILD SUCCESSFUL in 12s` or `BUILD FAILED`
    GRADLE_RESULT_RE = r"(?m)^BUILD (SUCCESSFUL|FAILED)\b(?: in (\S+))?";

    /// Matches: `> Task :compileJava` or `> Task :app:compileKotlin`
    GRADLE_TASK_RE = r"(?m)^> Task ([:\w]+)";

    /// Matches Gradle download lines:
    /// `> https://repo.maven.apache.org/...`
    /// or `Downloading https://...` or `Download https://...`
    GRADLE_DOWNLOAD_RE = r"(?m)^(?:> |Downloading |Download )https?://";

    /// Matches Gradle error/warning output
    GRADLE_ERROR_RE = r"(?m)^(?:e:|FAILURE:|> .+Exception|> .+Error|> Could not)";

    /// Matches Gradle "N actionable tasks: N executed"
    GRADLE_ACTIONABLE_RE = r"(?m)^(\d+) actionable tasks?:\s+(.+)";

    // ── Docker ──

    /// Matches Docker build step: `Step 3/12 : RUN apt-get update`
    /// or BuildKit format: `#5 [2/8] RUN apt-get update`
    DOCKER_STEP_RE = r"(?m)^(?:Step (\d+)/(\d+)|#\d+\s+\[(\d+)/(\d+)\])\s*:?\s*(.*)";

    /// Matches Docker layer cache: `---> Using cache` or `CACHED`
    DOCKER_CACHE_RE = r"(?m)^(?:--->|#\d+)\s+(?:Using cache|CACHED)";

    /// Matches Docker hash line: `---> abc123def456`
    DOCKER_HASH_RE = r"(?m)^--->\s+[0-9a-f]{12}";

    /// Matches Docker "Successfully built" or "Successfully tagged"
    DOCKER_SUCCESS_RE = r"(?m)^(?:Successfully (?:built|tagged)|naming to|exporting to image)";

    /// Matches Docker download progress: `Downloading [====>  ] 12.3MB/45.6MB`
    /// or `Extracting [====>  ]`
    DOCKER_PROGRESS_RE =
        r"(?m)^(?:Downloading|Extracting|Waiting|Pulling fs layer|Verifying Checksum|Download complete|Pull complete)\b";

    // ── .NET (dotnet build) ──

    /// Matches: `Build succeeded.` or `Build FAILED.`
    DOTNET_RESULT_RE = r"(?m)^Build (succeeded|FAILED)\.";

    /// Matches: `  Restored /path/to/project.csproj (in 1.23 s).`
    DOTNET_RESTORE_RE = r"(?m)^\s+Restored .+\.csproj";

    /// Matches: `  Determining projects to restore...`
    DOTNET_DETERMINING_RE = r"(?m)^\s+Determining projects to restore";

    /// Matches: `0 Warning(s)` and `0 Error(s)` in dotnet output
    DOTNET_COUNTS_RE = r"(?m)^\s+(\d+) (Warning|Error)\(s\)";

    // ── Terraform ──

    /// Matches: `Plan: 3 to add, 1 to change, 0 to destroy.`
    TF_PLAN_SUMMARY_RE =
        r"(?m)^Plan:\s+(\d+)\s+to add,\s+(\d+)\s+to change,\s+(\d+)\s+to destroy\.";

    /// Matches: `Apply complete! Resources: 3 added, 1 changed, 0 destroyed.`
    TF_APPLY_SUMMARY_RE =
        r"(?m)^Apply complete! Resources:\s+(\d+)\s+added,\s+(\d+)\s+changed,\s+(\d+)\s+destroyed\.";

    /// Matches terraform resource lines: `  # aws_instance.web will be created`
    TF_RESOURCE_RE = r"(?m)^\s+#\s+(\S+)\s+will be (created|destroyed|updated|replaced)";

    /// Matches terraform detail lines: `+ resource ...` or `~ resource ...` or `- resource ...`
    TF_DETAIL_RE = r"(?m)^\s+[+~-]\s+";

    /// Matches: `Terraform will perform the following actions:`
    TF_ACTIONS_HEADER_RE = r"(?m)^Terraform will perform the following actions:";
}

// ── Public Entry Point ─────────────────────────────────────────────────────

pub(crate) fn compress(raw_result: &str) -> CompressionResult {
    bash::compress(raw_result, compress_plain_build_text, compress_json)
}

fn compress_json(output: BashOutput<'_>) -> CompressionResult {
    let combined = output.combined();
    let exit = output.exit_code();
    let maven = output.original("command").contains("mvn");
    // Prefer Maven for mvn commands. Otherwise try it after the compiler diagnostics.
    type Handler = fn(&str, i64) -> Option<Streams>;
    let handlers: [(bool, Handler); 9] = [
        (maven, try_maven_compress),
        (true, try_rust_build_compress),
        (true, try_tsc_compress),
        (true, try_eslint_compress),
        (!maven, try_maven_compress),
        (true, try_gradle_compress),
        (true, try_docker_compress),
        (true, try_dotnet_compress),
        (true, try_terraform_compress),
    ];
    for (_, handler) in handlers.into_iter().filter(|(enabled, _)| *enabled) {
        if let Some(streams) = handler(&combined, exit) {
            return output.replace(streams);
        }
    }
    super::bash_generic::compress_json(output)
}

// ── Rust Build (cargo check / clippy) ───────────────────────────────────────

fn try_rust_build_compress(combined: &str, exit_code: i64) -> Option<Streams> {
    // Detect Rust output: look for "error[E" or "warning:" or "Compiling" in stderr
    if !combined.contains("Compiling")
        && !combined.contains("Checking")
        && !RUST_DIAG_RE.is_match(combined)
    {
        return None;
    }

    let mut error_count = 0usize;
    let mut warning_count = 0usize;
    for diag in RUST_DIAG_RE.captures_iter(combined) {
        match &diag[1] {
            "error" => error_count += 1,
            "warning" => warning_count += 1,
            _ => {}
        }
    }
    if error_count == 0 && exit_code == 0 {
        return Some(if warning_count == 0 {
            ("✅ Build clean".into(), String::new())
        } else {
            (
                format!("⚠️ Build succeeded with {warning_count} warnings"),
                extract_rust_diagnostics(combined, "warning"),
            )
        });
    }

    let errors = extract_rust_diagnostics(combined, "error");
    let warnings_brief = count_rust_warnings(combined);

    let mut new_stderr = format!("❌ {} errors", error_count);
    if warning_count > 0 {
        new_stderr.push_str(&format!(", {} warnings", warning_count));
    }
    new_stderr.push_str("\n\n");
    new_stderr.push_str(&errors);
    if !warnings_brief.is_empty() {
        new_stderr.push('\n');
        new_stderr.push_str(&warnings_brief);
    }

    let (capped, _) = filters::cap_lines(&new_stderr, MAX_COMPRESSED_LINES);
    Some((String::new(), capped))
}

/// Extract diagnostic blocks (error or warning) with their location context.
fn extract_rust_diagnostics(text: &str, severity: &str) -> String {
    let mut result = String::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if !RUST_DIAG_RE
            .captures(line)
            .is_some_and(|cap| &cap[1] == severity)
        {
            continue;
        }
        result.push_str(line);
        result.push('\n');
        // Look ahead without consuming the next diagnostic.
        for context in lines.clone().take(5) {
            if RUST_DIAG_RE.is_match(context) || RUST_FATAL_RE.is_match(context) {
                break;
            }
            if RUST_LOCATION_RE.is_match(context)
                || context.starts_with("  |")
                || context.trim().is_empty()
            {
                result.push_str(context);
                result.push('\n');
            }
        }
        result.push('\n');
    }
    result
}

/// Count duplicate warning text in order of first appearance.
fn count_rust_warnings(text: &str) -> String {
    let mut counts = HashMap::new();
    let mut order = Vec::new();
    for diagnostic in RUST_DIAG_RE.captures_iter(text) {
        let (_, [level, msg]) = diagnostic.extract();
        if level == "warning" {
            let count = counts.entry(msg).or_insert(0usize);
            if *count == 0 {
                order.push(msg);
            }
            *count += 1;
        }
    }
    let mut result = String::new();
    if !order.is_empty() {
        result.push_str("Warnings:\n");
    }
    for msg in order {
        let count = counts[msg];
        result.push_str("  ⚠️ ");
        result.push_str(msg);
        if count > 1 {
            result.push_str(&format!(" (×{count})"));
        }
        result.push('\n');
    }
    result
}

// ── TypeScript (tsc) ────────────────────────────────────────────────────────

fn capped_stdout(text: &str) -> Streams {
    (
        filters::cap_lines(text, MAX_COMPRESSED_LINES).0,
        String::new(),
    )
}

fn try_tsc_compress(combined: &str, exit_code: i64) -> Option<Streams> {
    // Detect tsc output
    if !TSC_ERROR_RE.is_match(combined) && !TSC_SUMMARY_RE.is_match(combined) {
        return None;
    }

    // Collect errors grouped by file
    let errors: Vec<String> = TSC_ERROR_RE
        .captures_iter(combined)
        .map(|cap| {
            format!(
                "{}({}:{}): {} {}: {}",
                &cap[1], &cap[2], &cap[3], &cap[4], &cap[5], &cap[6]
            )
        })
        .collect();

    if errors.is_empty() && exit_code == 0 {
        return Some(("✅ tsc: no errors".into(), String::new()));
    }

    let mut compressed = format!("❌ tsc: {} errors\n\n", errors.len());
    for error in &errors {
        compressed.push_str(error);
        compressed.push('\n');
    }

    // Append summary if present
    for line in combined.lines() {
        if TSC_SUMMARY_RE.is_match(line) {
            compressed.push('\n');
            compressed.push_str(line);
            compressed.push('\n');
        }
    }

    Some(capped_stdout(&compressed))
}

// ── ESLint ──────────────────────────────────────────────────────────────────

fn try_eslint_compress(combined: &str, exit_code: i64) -> Option<Streams> {
    let problems = ESLINT_PROBLEM_RE.is_match(combined);
    if !problems && !ESLINT_SUMMARY_RE.is_match(combined) {
        return None;
    }
    if exit_code == 0 && !problems {
        return Some(("✅ eslint: no problems".into(), String::new()));
    }

    let mut result = String::new();
    for line in combined.lines() {
        let header = !line.starts_with([' ', '\t']) && line.contains('/');
        let problem = !header && ESLINT_PROBLEM_RE.is_match(line);
        if header || (!problem && ESLINT_SUMMARY_RE.is_match(line)) {
            result.push('\n');
        } else if !problem {
            continue;
        }
        result.push_str(line);
        result.push('\n');
    }
    Some(capped_stdout(&result))
}

fn build_header(label: &str, timing: &str, tasks: usize, downloads: usize) -> String {
    let mut header = label.to_owned();
    if !timing.is_empty() {
        header.push_str(&format!(" ({timing})"));
    }
    header.push('\n');
    if tasks > 0 {
        header.push_str(&format!("[{tasks} tasks executed]\n"));
    }
    if downloads > 0 {
        header.push_str(&format!(
            "[{downloads} dependency download lines stripped]\n"
        ));
    }
    header
}

// ── Maven (mvn compile / package / install / verify) ────────────────────────

fn try_maven_compress(combined: &str, exit_code: i64) -> Option<Streams> {
    let build = MVN_BUILD_RESULT_RE.captures(combined);
    let downloads = MVN_DOWNLOAD_RE.find_iter(combined).count();
    if build.is_none() && downloads == 0 && !MVN_MODULE_RE.is_match(combined) {
        return None;
    }
    let label = if exit_code == 0 && build.is_some_and(|c| &c[1] == "SUCCESS") {
        "✅ Maven BUILD SUCCESS"
    } else {
        "❌ Maven BUILD FAILURE"
    };
    let timing = MVN_TIME_RE
        .captures(combined)
        .map_or("", |c| c.extract::<1>().1[0].trim());
    let mut result = build_header(label, timing, 0, downloads);
    let warnings: Vec<_> = MVN_WARNING_RE
        .captures_iter(combined)
        .map(|c| c.extract::<1>().1[0])
        .collect();
    let errors: Vec<_> = MVN_ERROR_RE
        .captures_iter(combined)
        .map(|c| c.extract::<1>().1[0])
        .collect();

    // Test summary (aggregate)
    if let Some([total_run, total_fail, total_err, total_skip]) =
        super::bash_test::surefire_totals(combined)
    {
        result.push_str(&format!(
            "Tests: {} run, {} failures, {} errors, {} skipped\n",
            total_run, total_fail, total_err, total_skip
        ));
    }

    // Compilation info
    for line in MVN_COMPILE_RE.captures_iter(combined) {
        result.push_str(&format!("[INFO] {}\n", &line[1]));
    }

    // Warnings (capped)
    if !warnings.is_empty() {
        let show = warnings.len().min(10);
        result.push_str(&format!("\n⚠️ {} warnings", warnings.len()));
        if warnings.len() > show {
            result.push_str(&format!(" (showing first {})", show));
        }
        result.push('\n');
        for w in warnings.iter().take(show) {
            result.push_str(&format!("  [WARNING] {}\n", w));
        }
    }

    // Errors (always keep all)
    if !errors.is_empty() {
        result.push_str(&format!("\n❌ {} errors:\n", errors.len()));
        for e in &errors {
            result.push_str(&format!("  [ERROR] {}\n", e));
        }
    }

    Some(capped_stdout(&result))
}

// ── Gradle Build ────────────────────────────────────────────────────────────

fn try_gradle_compress(combined: &str, exit_code: i64) -> Option<Streams> {
    let build = GRADLE_RESULT_RE.captures(combined);
    let tasks = GRADLE_TASK_RE.find_iter(combined).count();
    if build.is_none() && tasks == 0 {
        return None;
    }
    let label = match (build.as_ref().map(|c| &c[1]), exit_code) {
        (Some("SUCCESSFUL"), 0) => "✅ Gradle BUILD SUCCESSFUL",
        (None, 0) => "Gradle build",
        _ => "❌ Gradle BUILD FAILED",
    };
    let timing = build.and_then(|c| c.get(2)).map_or("", |m| m.as_str());
    let downloads = GRADLE_DOWNLOAD_RE.find_iter(combined).count();
    let mut result = build_header(label, timing, tasks, downloads);

    if let Some(cap) = GRADLE_ACTIONABLE_RE.captures(combined) {
        result.push_str(&format!("{} actionable tasks: {}\n", &cap[1], &cap[2]));
    }
    let errors: Vec<_> = GRADLE_ERROR_RE
        .find_iter(combined)
        .map(|m| m.as_str())
        .collect();
    // Errors (always keep)
    if !errors.is_empty() {
        result.push_str(&format!("\n❌ {} error lines:\n", errors.len()));
        for (i, e) in errors.iter().enumerate() {
            if i >= 20 {
                result.push_str(&format!("  ... and {} more\n", errors.len() - 20));
                break;
            }
            result.push_str(&format!("  {}\n", e));
        }
    }

    Some(capped_stdout(&result))
}

// ── Docker Build ────────────────────────────────────────────────────────────

fn try_docker_compress(combined: &str, exit_code: i64) -> Option<Streams> {
    let mut steps = DOCKER_STEP_RE.captures_iter(combined);
    let first = steps.next();
    let is_success = DOCKER_SUCCESS_RE.is_match(combined);
    if first.is_none() && !is_success {
        return None;
    }
    let total_steps = first
        .as_ref()
        .and_then(|c| c.get(2).or_else(|| c.get(4)))
        .map_or("?", |m| m.as_str());
    let noise_count = DOCKER_CACHE_RE.find_iter(combined).count()
        + DOCKER_HASH_RE.find_iter(combined).count()
        + DOCKER_PROGRESS_RE.find_iter(combined).count();

    let failed = !is_success || exit_code != 0;
    let mut result = if failed {
        let step = steps
            .last()
            .or(first)
            .and_then(|c| c.get(1).or_else(|| c.get(3)))
            .map_or("?", |m| m.as_str());
        format!("❌ Docker build failed at step {step}/{total_steps}\n")
    } else {
        format!("✅ Docker build: {total_steps} steps completed\n")
    };
    if noise_count > 0 {
        result.push_str(&format!(
            "[{} cache/hash/progress lines stripped]\n",
            noise_count
        ));
    }

    // Keep Step headlines (compact: one line per step)
    result.push_str("\nSteps:\n");
    // Only the final step contributes diagnostics. Bound the retained
    // prefix even for a failed command with a very long tail.
    let mut seen_step = false;
    let mut errors = String::new();
    let mut count = 0usize;
    for line in combined.lines() {
        if let Some(cap) = DOCKER_STEP_RE.captures(line) {
            let instr = cap.get(5).map_or("", |m| m.as_str());
            let step = cap
                .get(1)
                .or_else(|| cap.get(3))
                .map_or("?", |m| m.as_str());
            result.push_str(&format!("  {step}/{total_steps} {instr}\n"));
            seen_step = true;
            errors.clear();
            count = 0;
        } else if failed
            && seen_step
            && !line.trim().is_empty()
            && !DOCKER_CACHE_RE.is_match(line)
            && !DOCKER_HASH_RE.is_match(line)
            && !DOCKER_PROGRESS_RE.is_match(line)
        {
            count += 1;
            if count <= 30 {
                errors.push_str(&format!("  {line}\n"));
            }
        }
    }
    if count > 0 {
        result.push_str("\nError output:\n");
        result.push_str(&errors);
        if count > 30 {
            result.push_str(&format!("  ... and {} more lines\n", count - 30));
        }
    }

    // Extract "Successfully tagged" info
    for line in combined.lines() {
        if DOCKER_SUCCESS_RE.is_match(line) {
            result.push_str(&format!("\n{}\n", line.trim()));
        }
    }

    Some(capped_stdout(&result))
}

// ── .NET (dotnet build) ─────────────────────────────────────────────────────

fn try_dotnet_compress(combined: &str, exit_code: i64) -> Option<Streams> {
    let (_, [build_result]) = DOTNET_RESULT_RE.captures(combined)?.extract();
    let restored = DOTNET_RESTORE_RE.find_iter(combined).count()
        + DOTNET_DETERMINING_RE.find_iter(combined).count();

    let mut warnings = 0u32;
    let mut errors = 0u32;
    for cap in DOTNET_COUNTS_RE.captures_iter(combined) {
        let (_, [n, kind]) = cap.extract();
        let count = n.parse::<u32>().unwrap_or_default();
        match kind {
            "Warning" => warnings += count,
            "Error" => errors += count,
            _ => {}
        }
    }
    let mut result = String::new();

    if build_result == "succeeded" && exit_code == 0 {
        result.push_str("✅ dotnet build succeeded");
    } else {
        result.push_str("❌ dotnet build FAILED");
    }
    if warnings > 0 {
        result.push_str(&format!(" ({} warnings)", warnings));
    }
    if errors > 0 {
        result.push_str(&format!(" ({} errors)", errors));
    }
    result.push('\n');

    if restored > 0 {
        result.push_str(&format!("[{} NuGet restore lines stripped]\n", restored));
    }

    // Keep error/warning lines
    for line in combined.lines() {
        let trimmed = line.trim();
        if trimmed.contains(": error ") || trimmed.contains(": warning ") {
            result.push_str(line);
            result.push('\n');
        }
    }

    Some(capped_stdout(&result))
}

// ── Terraform ───────────────────────────────────────────────────────────────

fn try_terraform_compress(combined: &str, exit_code: i64) -> Option<Streams> {
    // Detect Terraform output by summary or actions header
    let plan = TF_PLAN_SUMMARY_RE.captures(combined);
    let apply = TF_APPLY_SUMMARY_RE.captures(combined);
    if plan.is_none() && apply.is_none() && !TF_ACTIONS_HEADER_RE.is_match(combined) {
        return None;
    }

    let counts = |cap: regex::Captures<'_>| {
        let (_, raw) = cap.extract::<3>();
        raw.map(|n| n.parse::<u32>().unwrap_or_default())
    };
    let mut result = String::new();
    if let Some([add, change, destroy]) = plan.map(counts) {
        if add == 0 && change == 0 && destroy == 0 {
            result.push_str("✅ Terraform plan: no changes\n");
        } else {
            result.push_str(&format!(
                "📋 Terraform plan: +{} add, ~{} change, -{} destroy\n",
                add, change, destroy
            ));
        }
    }

    // Extract apply summary
    if let Some([add, change, destroy]) = apply.map(counts) {
        result.push_str(&format!(
            "✅ Terraform apply: {} added, {} changed, {} destroyed\n",
            add, change, destroy
        ));
    }

    // Keep resource action lines (compact)
    let mut resources = String::new();
    let mut total = 0usize;
    for resource in TF_RESOURCE_RE.captures_iter(combined) {
        let (_, [name, action]) = resource.extract();
        resources.push_str(&format!("  {name} will be {action}\n"));
        total += 1;
    }
    if total > 0 {
        result.push_str(&format!("\nResources ({total}):\n"));
        result.push_str(&resources);
    }

    let detail_count = TF_DETAIL_RE.find_iter(combined).count();
    if detail_count > 0 {
        result.push_str(&format!(
            "\n[{} resource detail lines stripped]\n",
            detail_count
        ));
    }

    // On failure, keep error lines
    if exit_code != 0 {
        result.push('\n');
        for line in combined.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with("Error:")
                || trimmed.starts_with("╷")
                || trimmed.starts_with("│")
                || trimmed.starts_with("╵")
            {
                result.push_str(line);
                result.push('\n');
            }
        }
    }

    Some(capped_stdout(&result))
}

/// Fallback for non-JSON build output.
fn compress_plain_build_text(text: &str) -> CompressionResult {
    let clean = filters::strip_ansi(text);
    let collapsed = filters::collapse_blank_lines(&clean);
    bash::cap_text(text, &collapsed, MAX_COMPRESSED_LINES)
}

// ── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::super::tests::make_bash_json;
    use super::*;

    fn pad(s: &str) -> String {
        format!("{}{}", s, "x".repeat(MIN_COMPRESS_LEN))
    }

    // ── Rust build ──

    #[test]
    fn rust_clean_build() {
        let stderr = &pad("   Compiling foo v0.1.0\n   Compiling bar v0.2.0\n    Checking baz v0.3.0\n    Finished dev [unoptimized + debuginfo] target(s) in 2.34s\n");
        let input = make_bash_json("cargo check", "", stderr, 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ Build clean"));
    }

    #[test]
    fn rust_build_with_warnings() {
        let stderr = &pad("\
   Compiling foo v0.1.0
warning: unused variable `x`
 --> src/main.rs:10:9
  |
10 |     let x = 1;
  |         ^
  = help: consider prefixing with an underscore

    Finished dev [unoptimized + debuginfo] target(s)
");
        let input = make_bash_json("cargo check", "", stderr, 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("⚠️"));
        assert!(result.compressed.contains("warning"));
    }

    #[test]
    fn rust_build_errors() {
        let stderr = &pad("\
   Compiling foo v0.1.0
error[E0308]: mismatched types
 --> src/main.rs:5:12
  |
5 |     let x: u32 = \"hello\";
  |            ---   ^^^^^^^ expected `u32`, found `&str`

error: could not compile `foo` (bin \"foo\") due to 1 previous error
");
        let input = make_bash_json("cargo check", "", stderr, 1);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("❌"));
        assert!(result.compressed.contains("error"));
        let json: serde_json::Value = serde_json::from_str(&result.compressed).unwrap();
        let stderr = json["stderr"].as_str().unwrap();
        assert!(stderr.contains("error[E0308]: mismatched types"));
        assert!(stderr.contains("src/main.rs:5:12"));
    }

    // ── tsc ──

    #[test]
    fn tsc_errors() {
        let stdout = &pad("\
src/index.ts(10,5): error TS2304: Cannot find name 'foo'.
src/index.ts(15,8): error TS2345: Argument of type 'string' is not assignable to parameter of type 'number'.
src/utils.ts(3,1): error TS1005: ';' expected.

Found 3 errors in 2 files.
");
        let input = make_bash_json("tsc", stdout, "", 1);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("❌ tsc: 3 errors"));
        assert!(result.compressed.contains("TS2304"));
        assert!(result.compressed.contains("TS2345"));
    }

    // ── ESLint ──

    #[test]
    fn eslint_problems() {
        let stdout = &pad("\
/src/App.tsx
  10:5   error  Unexpected var, use let or const instead  no-var
  15:1   warning  Missing semicolon                        semi

/src/utils.ts
  3:10   error  'foo' is not defined                      no-undef

✖ 3 problems (2 errors, 1 warning)
");
        let input = make_bash_json("eslint", stdout, "", 1);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("error"));
        assert!(result.compressed.contains("no-var") || result.compressed.contains("problems"));
    }

    // ── Fallback ──

    #[test]
    fn plain_text_fallback() {
        let big = "error line\n".repeat(300);
        let result = compress(&big);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("lines omitted"));
    }

    // ── Maven ──

    #[test]
    fn maven_build_success() {
        let stdout = &pad("\
[INFO] Scanning for projects...
[INFO] 
[INFO] ----------------------< com.example:myapp >-----------------------
[INFO] Building myapp 1.0.0-SNAPSHOT
[INFO] --------------------------------[ jar ]---------------------------------
[INFO] Downloading from central: https://repo.maven.apache.org/maven2/org/apache/maven/plugins/maven-resources-plugin/3.3.1/maven-resources-plugin-3.3.1.pom
[INFO] Downloaded from central: https://repo.maven.apache.org/maven2/org/apache/maven/plugins/maven-resources-plugin/3.3.1/maven-resources-plugin-3.3.1.pom (8.2 kB at 45 kB/s)
[INFO] Downloading from central: https://repo.maven.apache.org/maven2/org/apache/commons/commons-lang3/3.12.0/commons-lang3-3.12.0.jar
[INFO] Downloaded from central: https://repo.maven.apache.org/maven2/org/apache/commons/commons-lang3/3.12.0/commons-lang3-3.12.0.jar (587 kB at 1.2 MB/s)
[INFO] Downloading from central: https://repo.maven.apache.org/maven2/com/fasterxml/jackson/core/jackson-databind/2.15.0/jackson-databind-2.15.0.jar
[INFO] Downloaded from central: https://repo.maven.apache.org/maven2/com/fasterxml/jackson/core/jackson-databind/2.15.0/jackson-databind-2.15.0.jar (1.6 MB at 3.2 MB/s)
[INFO] 
[INFO] --- maven-resources-plugin:3.3.1:resources (default-resources) @ myapp ---
[INFO] --- maven-compiler-plugin:3.11.0:compile (default-compile) @ myapp ---
[INFO] Compiling 42 source files to /target/classes
[INFO] 
[INFO] --- maven-surefire-plugin:3.1.2:test (default-test) @ myapp ---
[INFO] Tests run: 15, Failures: 0, Errors: 0, Skipped: 2
[INFO] 
[INFO] --- maven-jar-plugin:3.3.0:jar (default-jar) @ myapp ---
[INFO] Building jar: /target/myapp-1.0.0-SNAPSHOT.jar
[INFO] 
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
[INFO] ------------------------------------------------------------------------
[INFO] Total time:  12.345 s
[INFO] Finished at: 2024-01-15T10:30:00Z
[INFO] ------------------------------------------------------------------------
");
        let input = make_bash_json("mvn clean install", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed, "Maven output should be compressed");
        assert!(result.compressed.contains("✅ Maven BUILD SUCCESS"));
        assert!(result.compressed.contains("12.345 s"));
        // Download noise should be summarized, not shown line-by-line
        assert!(result.compressed.contains("download lines stripped"));
        assert!(!result.compressed.contains("repo.maven.apache.org"));
        // Test summary should be present
        assert!(result.compressed.contains("15 run"));
        // Compilation info
        assert!(result.compressed.contains("42 source files"));
    }

    #[test]
    fn maven_build_failure_with_errors() {
        let stdout = &pad("\
[INFO] Scanning for projects...
[INFO] Building myapp 1.0.0-SNAPSHOT
[INFO] --- maven-compiler-plugin:3.11.0:compile (default-compile) @ myapp ---
[INFO] Compiling 10 source files to /target/classes
[ERROR] /src/main/java/com/example/App.java:[15,20] error: cannot find symbol
[ERROR]   symbol:   variable foo
[ERROR]   location: class com.example.App
[ERROR] /src/main/java/com/example/Service.java:[42,10] error: incompatible types
[WARNING] Some deprecated API usage in module X
[WARNING] Another warning about something
[INFO] ------------------------------------------------------------------------
[INFO] BUILD FAILURE
[INFO] ------------------------------------------------------------------------
[INFO] Total time:  3.456 s
");
        let input = make_bash_json("mvn compile", stdout, "", 1);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("❌ Maven BUILD FAILURE"));
        assert!(result.compressed.contains("3.456 s"));
        // Errors should be kept
        assert!(result.compressed.contains("cannot find symbol"));
        assert!(result.compressed.contains("incompatible types"));
        // Warnings summary
        assert!(result.compressed.contains("warning"));
    }

    #[test]
    fn maven_heavy_download_noise_stripped() {
        // Simulate 200+ download lines (common for fresh builds)
        let mut stdout = String::new();
        stdout.push_str("[INFO] Scanning for projects...\n");
        stdout.push_str("[INFO] Building myapp 1.0.0\n");
        for i in 0..100 {
            stdout.push_str(&format!(
                "[INFO] Downloading from central: https://repo.maven.apache.org/artifact-{}.jar\n",
                i
            ));
            stdout.push_str(&format!(
                "[INFO] Downloaded from central: https://repo.maven.apache.org/artifact-{}.jar (100 kB)\n",
                i
            ));
        }
        stdout.push_str("[INFO] --- maven-compiler-plugin:3.11.0:compile ---\n");
        stdout.push_str("[INFO] Compiling 5 source files\n");
        stdout.push_str("[INFO] BUILD SUCCESS\n");
        stdout.push_str("[INFO] Total time:  45.678 s\n");

        let input = make_bash_json("mvn clean install", &stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ Maven BUILD SUCCESS"));
        assert!(result
            .compressed
            .contains("200 dependency download lines stripped"));
        // Original was ~200 lines of downloads, compressed should be much shorter
        assert!(result.compressed.len() < input.len() / 2);
    }

    #[test]
    fn maven_test_with_surefire_summary() {
        let stdout = &pad("\
[INFO] --- maven-surefire-plugin:3.1.2:test (default-test) @ module-a ---
Tests run: 20, Failures: 0, Errors: 0, Skipped: 1
[INFO] --- maven-surefire-plugin:3.1.2:test (default-test) @ module-b ---
Tests run: 35, Failures: 2, Errors: 1, Skipped: 0
[INFO] BUILD FAILURE
[INFO] Total time:  8.123 s
[ERROR] There are test failures.
");
        let input = make_bash_json("mvn test", stdout, "", 1);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("❌ Maven BUILD FAILURE"));
        // Aggregate test counts: 20+35=55 run, 0+2=2 failures, 0+1=1 errors, 1+0=1 skipped
        assert!(result.compressed.contains("55 run"));
        assert!(result.compressed.contains("2 failures"));
        assert!(result.compressed.contains("1 errors"));
    }

    // ── Gradle ──

    #[test]
    fn gradle_build_success() {
        let stdout = &pad("\
> Task :compileJava
> Task :processResources
> Task :classes
> Task :jar
> Task :assemble
> Task :compileTestJava
> Task :testClasses
> Task :test
> Task :check
> Task :build

BUILD SUCCESSFUL in 12s
8 actionable tasks: 8 executed
");
        let input = make_bash_json("gradle build", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ Gradle BUILD SUCCESSFUL"));
        assert!(result.compressed.contains("12s"));
        assert!(result.compressed.contains("8 actionable tasks"));
    }

    #[test]
    fn gradle_build_failure() {
        let stdout = &pad("\
> Task :compileJava
> Task :compileKotlin FAILED

FAILURE: Build failed with an exception.

> Could not resolve all files for configuration ':compileClasspath'.
> Could not find com.example:missing-lib:1.0.0.

BUILD FAILED in 5s
2 actionable tasks: 1 executed, 1 failed
");
        let input = make_bash_json("./gradlew build", stdout, "", 1);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("❌ Gradle BUILD FAILED"));
        // Errors should be kept
        assert!(result.compressed.contains("Could not"));
    }

    #[test]
    fn gradle_download_noise() {
        let mut stdout = String::new();
        for i in 0..50 {
            stdout.push_str(&format!(
                "> https://repo.maven.apache.org/maven2/artifact-{}.jar\n",
                i
            ));
        }
        stdout.push_str("> Task :compileJava\n");
        stdout.push_str("> Task :build\n");
        stdout.push_str("BUILD SUCCESSFUL in 20s\n");
        stdout.push_str("2 actionable tasks: 2 executed\n");

        let input = make_bash_json("gradle build", &stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ Gradle BUILD SUCCESSFUL"));
        assert!(result
            .compressed
            .contains("50 dependency download lines stripped"));
    }

    // ── Docker ──

    #[test]
    fn docker_build_success() {
        let stdout = &pad("\
Sending build context to Docker daemon  15.36kB
Step 1/8 : FROM node:18-alpine
---> abc123def456
Step 2/8 : WORKDIR /app
---> Using cache
---> def456abc789
Step 3/8 : COPY package*.json ./
---> Using cache
---> 789abc123def
Step 4/8 : RUN npm install
---> Using cache
---> aaa111bbb222
Step 5/8 : COPY . .
---> abc111222333
Step 6/8 : RUN npm run build
---> ccc333ddd444
Step 7/8 : EXPOSE 3000
---> ddd444eee555
Step 8/8 : CMD [\"node\", \"dist/index.js\"]
---> eee555fff666
Successfully built eee555fff666
Successfully tagged myapp:latest
");
        let input = make_bash_json("docker build -t myapp:latest .", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result
            .compressed
            .contains("✅ Docker build: 8 steps completed"));
        // Hash/cache noise should be stripped
        assert!(result
            .compressed
            .contains("cache/hash/progress lines stripped"));
        assert!(!result.compressed.contains("abc123def456"));
        // Should keep step summaries
        assert!(result.compressed.contains("npm install"));
        // Should keep success tag
        assert!(result
            .compressed
            .contains("Successfully tagged myapp:latest"));
    }

    #[test]
    fn docker_build_failure() {
        let stdout = &pad("\
Sending build context to Docker daemon  15.36kB
Step 1/5 : FROM node:18-alpine
---> abc123def456
Step 2/5 : WORKDIR /app
---> def456abc789
Step 3/5 : RUN apt-get install -y missing-package
The command '/bin/sh -c apt-get install -y missing-package' returned a non-zero code: 100
");
        let input = make_bash_json("docker build .", stdout, "", 1);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("❌ Docker build failed"));
        // Error details should be kept
        assert!(result.compressed.contains("non-zero code"));
    }

    // ── dotnet ──

    #[test]
    fn dotnet_build_success() {
        let stdout = &pad("\
Microsoft (R) Build Engine version 17.0.0+c9eb9dd64 for .NET
  Determining projects to restore...
  Restored /src/MyApp/MyApp.csproj (in 1.23 s).
  Restored /src/MyLib/MyLib.csproj (in 0.45 s).
  MyLib -> /src/MyLib/bin/Debug/net8.0/MyLib.dll
  MyApp -> /src/MyApp/bin/Debug/net8.0/MyApp.dll

Build succeeded.
    0 Warning(s)
    0 Error(s)

Time Elapsed 00:00:03.45
");
        let input = make_bash_json("dotnet build", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ dotnet build succeeded"));
        assert!(result.compressed.contains("NuGet restore lines stripped"));
    }

    #[test]
    fn dotnet_build_failure() {
        let stdout = &pad("\
Microsoft (R) Build Engine version 17.0.0+c9eb9dd64 for .NET
  Determining projects to restore...
  Restored /src/MyApp/MyApp.csproj (in 0.5 s).
  /src/MyApp/Program.cs(10,20): error CS0103: The name 'foo' does not exist in the current context
  /src/MyApp/Program.cs(15,5): warning CS0168: The variable 'x' is declared but never used

Build FAILED.
    1 Warning(s)
    1 Error(s)
");
        let input = make_bash_json("dotnet build", stdout, "", 1);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("❌ dotnet build FAILED"));
        assert!(result.compressed.contains("1 warnings"));
        assert!(result.compressed.contains("1 errors"));
        // Should keep the error line
        assert!(result.compressed.contains("error CS0103"));
    }

    // ── Terraform ──

    #[test]
    fn terraform_plan_changes() {
        let stdout = &pad("\
Terraform used the selected providers to generate the following execution plan.

Terraform will perform the following actions:

  # aws_instance.web will be created
  + resource \"aws_instance\" \"web\" {
      + ami           = \"ami-12345678\"
      + instance_type = \"t2.micro\"
      + tags          = {
          + \"Name\" = \"web\"
        }
    }

  # aws_s3_bucket.data will be created
  + resource \"aws_s3_bucket\" \"data\" {
      + bucket = \"my-data-bucket\"
    }

  # aws_security_group.web will be updated in-place
  ~ resource \"aws_security_group\" \"web\" {
      ~ ingress = [
          + { from_port = 443 }
        ]
    }

Plan: 2 to add, 1 to change, 0 to destroy.
");
        let input = make_bash_json("terraform plan", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result
            .compressed
            .contains("Terraform plan: +2 add, ~1 change, -0 destroy"));
        // Should list resources
        assert!(result
            .compressed
            .contains("aws_instance.web will be created"));
        assert!(result
            .compressed
            .contains("aws_s3_bucket.data will be created"));
        // Should strip detail lines
        assert!(result.compressed.contains("resource detail lines stripped"));
        // Should NOT contain full resource blocks
        assert!(!result.compressed.contains("ami-12345678"));
    }

    #[test]
    fn terraform_apply_success() {
        let stdout = &pad("\
aws_instance.web: Creating...
aws_instance.web: Still creating... [10s elapsed]
aws_instance.web: Creation complete after 15s [id=i-1234567890abcdef0]
aws_s3_bucket.data: Creating...
aws_s3_bucket.data: Creation complete after 2s [id=my-data-bucket]

Apply complete! Resources: 2 added, 0 changed, 0 destroyed.
");
        let input = make_bash_json("terraform apply -auto-approve", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result
            .compressed
            .contains("✅ Terraform apply: 2 added, 0 changed, 0 destroyed"));
    }

    #[test]
    fn terraform_plan_no_changes() {
        let stdout = &pad("\
No changes. Your infrastructure matches the configuration.

Plan: 0 to add, 0 to change, 0 to destroy.
");
        let input = make_bash_json("terraform plan", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ Terraform plan: no changes"));
    }

    #[test]
    fn warnings_grouped_by_message() {
        let stderr = "\
warning: unused variable `x`
warning: unused variable `y`
warning: unused variable `z`
warning: dead code
warning: dead code
warning: dead code
warning: dead code
";
        let result = count_rust_warnings(stderr);
        assert!(result.contains("unused variable `x`"));
        assert!(result.contains("dead code (×4)"));
        // Each unique message should appear once with count
        assert!(!result.contains("unused variable `x` (×"));
    }

    // ── Edge cases ──

    #[test]
    fn count_rust_warnings_by_multiplicity() {
        assert!(count_rust_warnings("no warnings here").is_empty());
        for count in [1, 5] {
            let result = count_rust_warnings(&"warning: unused variable `x`\n".repeat(count));
            assert_eq!(result.matches("unused variable `x`").count(), 1);
            assert_eq!(result.contains("(×"), count > 1);
            if count > 1 {
                assert!(result.contains("unused variable `x` (×5)"));
            }
        }
    }
}
