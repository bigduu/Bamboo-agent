//! Compression for package manager output: `npm install`, `cargo build`, `pip install`, etc.
//!
//! **Strategy:**
//! - Success → single-line summary: `"✅ npm install: added N packages in Xs"`
//! - Drop progress bars, download indicators, tree output
//! - Keep warnings and audit notices

use regex::Regex;
use std::sync::LazyLock;

use super::filters;
use super::CompressionResult;

#[cfg(test)]
use super::bash::MIN_COMPRESS_LEN;
use super::bash::{self, BashOutput};

/// Max lines for compressed package output.
const MAX_OUTPUT_LINES: usize = 80;

// ── npm ──

regex_patterns! {
    /// Matches: `added 150 packages in 8s` or `added 150 packages, and audited 200 packages in 12s`
    NPM_ADDED_RE = r"added (\d+) packages?(?:.*in\s+(\S+))?";

    /// Matches npm audit summary: `found 0 vulnerabilities`
    NPM_AUDIT_RE = r"found (\d+) vulnerabilit";

    /// Matches npm progress/download noise
    NPM_NOISE_RE = r"(?:npm (?:warn|notice|http)|GET |reify:|timing |idealTree)";

    // ── cargo build ──

    /// Matches: `Compiling foo v0.1.0`
    CARGO_COMPILE_RE = r"^\s+(Compiling|Downloading|Downloaded|Updating)\s+\S+";

    /// Matches: `Finished dev [unoptimized + debuginfo] target(s) in 12.34s`
    CARGO_FINISHED_RE = r"Finished\s+.+in\s+(\S+)";

    // ── pip ──

    /// Matches: `Successfully installed foo-1.0.0 bar-2.0.0`
    PIP_INSTALLED_RE = r"Successfully installed (.+)";

    /// Matches pip download progress: `Downloading foo-1.0.tar.gz (100 kB)` or `━━━━`
    PIP_NOISE_RE = r"(?:Downloading |━+|Collecting |Using cached |Preparing metadata)";

    // ── yarn / pnpm ──

    /// Matches: `Done in 3.5s.` or `✨ Done in 3.5s.`
    YARN_DONE_RE = r"Done in\s+(\S+)";

    // ── Go ──

    /// Matches: `go: downloading github.com/foo/bar v1.2.3`
    GO_DOWNLOAD_RE = r"(?m)^go: (?:downloading|finding|extracting)\s+\S+";

    /// Matches: `go: added github.com/foo/bar v1.2.3` (go get output)
    GO_ADDED_RE = r"(?m)^go: added\s+\S+";

    // ── Composer (PHP) ──

    /// Matches: `- Installing foo/bar (v1.2.3)` or `- Upgrading foo/bar (v1.0 => v2.0)`
    COMPOSER_INSTALL_RE = r"(?m)^\s+-\s+(?:Installing|Upgrading|Removing)\s+\S+";

    /// Matches: `Downloading (100%)`
    COMPOSER_NOISE_RE = r"(?m)^(?:\s+Downloading|\s+-\s+Loading)";

    /// Matches: `Package manifest generated successfully.` or `Generating optimized autoload files`
    COMPOSER_DONE_RE = r"(?m)^(?:Package manifest generated|Generating (?:optimized )?autoload)";

    // ── Bundler (Ruby) ──

    /// Matches: `Fetching gem metadata from https://rubygems.org/`
    BUNDLER_FETCH_RE = r"(?m)^(?:Fetching |Downloading |Installing )\S+";

    /// Matches: `Bundle complete! 42 Gemfile dependencies, 120 gems now installed.`
    BUNDLER_DONE_RE = r"(?m)^Bundle complete!\s+(\d+)\s+Gemfile dependencies?,\s+(\d+)\s+gems?";

    // ── Gradle deps ──

    /// Matches Gradle dependency tree lines: `+--- org.foo:bar:1.0`
    GRADLE_DEP_RE = r"(?m)^[|+\\]\-\-\-";

    // ── dotnet restore / NuGet ──

    /// Matches: `  Restored /path/project.csproj`
    DOTNET_PKG_RESTORE_RE = r"(?m)^\s+Restored\s+\S+\.csproj";
}

// ── Public Entry Point ─────────────────────────────────────────────────────

pub(crate) fn compress(raw_result: &str) -> CompressionResult {
    bash::compress(raw_result, compress_plain_package_text, compress_json)
}

fn compress_json(output: BashOutput<'_>) -> CompressionResult {
    let command = output.original("command");
    let combined = output.combined();
    let exit = output.exit_code();
    type Handler = fn(&str, i64) -> Option<String>;
    // Command matches take precedence over content signatures. Keep these in order:
    // e.g. a pnpm invocation can fall through from the npm rule.
    let commands: [(&[&str], Handler); 9] = [
        (&["npm"], compress_npm),
        (&["cargo build", "cargo install"], compress_cargo_build),
        (&["pip"], compress_pip),
        (&["yarn", "pnpm"], compress_yarn_pnpm),
        (&["go mod", "go get"], compress_go_mod),
        (&["composer"], compress_composer),
        (&["bundle", "gem install"], compress_bundler),
        (&["gradle dep", "gradlew dep"], compress_gradle_deps),
        (&["dotnet restore", "nuget"], compress_dotnet_restore),
    ];
    for (words, handler) in commands {
        if words.iter().any(|word| command.contains(word)) {
            if let Some(summary) = handler(&combined, exit) {
                return output.replace((summary, String::new()));
            }
        }
    }
    let signatures: [(&LazyLock<Regex>, Handler); 4] = [
        (&NPM_ADDED_RE, compress_npm),
        (&CARGO_FINISHED_RE, compress_cargo_build),
        (&GO_DOWNLOAD_RE, compress_go_mod),
        (&BUNDLER_DONE_RE, compress_bundler),
    ];
    for (pattern, handler) in signatures {
        if pattern.is_match(&combined) {
            if let Some(summary) = handler(&combined, exit) {
                return output.replace((summary, String::new()));
            }
        }
    }
    super::bash_generic::compress_json(output)
}

fn compress_npm(text: &str, exit: i64) -> Option<String> {
    let added = NPM_ADDED_RE.captures(text);
    let audit = NPM_AUDIT_RE.captures(text);
    if added.is_none() && audit.is_none() {
        return None;
    }
    if exit != 0 {
        return Some(important_lines(text));
    }
    let summary = if let Some(packages) = added {
        let mut summary = format!("✅ npm install: added {} packages", &packages[1]);
        if let Some(time) = packages.get(2) {
            summary.push_str(&format!(" in {}", time.as_str()));
        }
        if let Some(n) = audit
            .and_then(|c| c[1].parse::<u32>().ok())
            .filter(|n| *n > 0)
        {
            summary.push_str(&format!(", {n} vulnerabilities"));
        }
        summary
    } else {
        "✅ npm install completed".to_string()
    };
    Some(with_warnings(summary, warnings(text)))
}

fn compress_cargo_build(text: &str, exit: i64) -> Option<String> {
    let finished = CARGO_FINISHED_RE.captures(text);
    if finished.is_none() && !CARGO_COMPILE_RE.is_match(text) {
        return None;
    }
    if exit != 0 {
        return Some(important_lines(text));
    }
    let compiled = text
        .lines()
        .filter(|l| l.trim_start().starts_with("Compiling"))
        .count();
    let mut summary = format!("✅ cargo build: compiled {compiled} crates");
    if let Some(cap) = finished {
        summary.push_str(&format!(" in {}", &cap[1]));
    }
    let diagnostics = select_lines(text, |line| {
        let line = line.trim();
        line.starts_with("warning:") || line.starts_with("error:")
    });
    Some(with_warnings(
        summary,
        filters::cap_lines(&diagnostics, 30).0,
    ))
}

fn compress_pip(text: &str, exit: i64) -> Option<String> {
    let installed = PIP_INSTALLED_RE.captures(text);
    if installed.is_none() && !PIP_NOISE_RE.is_match(text) {
        return None;
    }
    if exit != 0 {
        return Some(important_lines(text));
    }
    // The legacy noise-only success message counts one placeholder package.
    let n = installed.map_or(1, |c| c[1].split_whitespace().count());
    Some(format!("✅ pip install: {n} packages installed"))
}

fn compress_yarn_pnpm(text: &str, exit: i64) -> Option<String> {
    if exit == 0 {
        if let Some(c) = YARN_DONE_RE.captures(text) {
            return Some(format!("✅ install completed in {}", &c[1]));
        }
    }
    Some(important_lines(text))
}

fn select_lines(text: &str, keep: impl Fn(&str) -> bool) -> String {
    let mut result = String::new();
    for line in text.lines().filter(|line| keep(line)) {
        result.push_str(line);
        result.push('\n');
    }
    result
}

fn warnings(text: &str) -> String {
    let selected = select_lines(text, |line| {
        let lower = line.to_lowercase();
        (lower.contains("warn") || lower.contains("deprecated"))
            && (!NPM_NOISE_RE.is_match(line) || line.contains("WARN"))
    });
    filters::cap_lines(&selected, 20).0
}

fn with_warnings(mut summary: String, warnings: String) -> String {
    if !warnings.is_empty() {
        summary.push('\n');
        summary.push_str(&warnings);
    }
    summary
}

fn important_lines(text: &str) -> String {
    let selected = select_lines(text, |line| {
        let lower = line.to_lowercase();
        ["error", "warn", "fail", "not found", "permission denied"]
            .iter()
            .any(|word| lower.contains(word))
            || NPM_ADDED_RE.is_match(line)
            || CARGO_FINISHED_RE.is_match(line)
            || PIP_INSTALLED_RE.is_match(line)
            || YARN_DONE_RE.is_match(line)
    });
    filters::cap_lines(
        if selected.is_empty() { text } else { &selected },
        MAX_OUTPUT_LINES,
    )
    .0
}

fn package_report(mut summary: String, text: &str, stripped: usize, label: &str) -> String {
    summary.push('\n');
    if stripped > 0 {
        summary.push_str(&format!("[{stripped} {label} lines stripped]\n"));
    }
    summary.push_str(&warnings(text));
    filters::cap_lines(&summary, MAX_OUTPUT_LINES).0
}

fn compress_go_mod(text: &str, exit: i64) -> Option<String> {
    let downloaded = GO_DOWNLOAD_RE.find_iter(text).count();
    let added = GO_ADDED_RE.find_iter(text).count();
    if downloaded == 0 && added == 0 {
        return None;
    }
    let mut summary = String::from(if exit == 0 {
        "✅ go mod:"
    } else {
        "❌ go mod failed:"
    });
    if downloaded > 0 {
        summary.push_str(&format!(" {downloaded} modules downloaded"));
    }
    if added > 0 {
        summary.push_str(&format!(" {added} added"));
    }
    Some(package_report(summary, text, 0, ""))
}

fn compress_composer(text: &str, exit: i64) -> Option<String> {
    let n = COMPOSER_INSTALL_RE.find_iter(text).count();
    if n == 0 && !COMPOSER_DONE_RE.is_match(text) {
        return None;
    }
    let summary = if exit == 0 {
        format!("✅ composer: {n} packages installed")
    } else {
        format!("❌ composer failed ({n} packages)")
    };
    Some(package_report(
        summary,
        text,
        COMPOSER_NOISE_RE.find_iter(text).count(),
        "download/progress",
    ))
}

fn compress_bundler(text: &str, exit: i64) -> Option<String> {
    let n = BUNDLER_FETCH_RE.find_iter(text).count();
    let summary = if let Some(c) = BUNDLER_DONE_RE.captures(text) {
        format!(
            "✅ bundle: {} dependencies, {} gems installed",
            &c[1], &c[2]
        )
    } else if exit == 0 {
        format!("✅ bundle install complete ({n} fetched)")
    } else {
        "❌ bundle install failed".to_owned()
    };
    Some(package_report(summary, text, n, "fetch/install"))
}

fn compress_gradle_deps(text: &str, _exit: i64) -> Option<String> {
    let n = GRADLE_DEP_RE.find_iter(text).count();
    (n > 0).then(|| format!("Gradle dependency tree: {n} entries\n[tree output stripped]\n"))
}

fn compress_dotnet_restore(text: &str, exit: i64) -> Option<String> {
    let n = DOTNET_PKG_RESTORE_RE.find_iter(text).count();
    if n == 0 {
        return None;
    }
    let mut result = if exit == 0 {
        format!("✅ dotnet restore: {n} projects restored\n")
    } else {
        format!("❌ dotnet restore failed ({n} partial)\n")
    };
    result.push_str(&select_lines(text, |line| {
        line.contains("error NU") || line.contains("error :")
    }));
    Some(filters::cap_lines(&result, MAX_OUTPUT_LINES).0)
}

fn compress_plain_package_text(text: &str) -> CompressionResult {
    let clean = filters::strip_ansi(text);
    bash::cap_text(text, &clean, MAX_OUTPUT_LINES)
}

// ── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::super::tests::make_bash_json;
    use super::*;

    fn pad(s: &str) -> String {
        format!("{}{}", s, "x".repeat(MIN_COMPRESS_LEN))
    }

    // ── npm ──

    #[test]
    fn npm_install_reports_nonzero_vulnerabilities() {
        for (log, summary) in [
            ("npm warn deprecated glob@7.2.3\nadded 150 packages, and audited 200 packages in 8s\nfound 0 vulnerabilities\n", "added 150 packages in 8s"),
            ("added 100 packages in 5s\n5 vulnerabilities (3 moderate, 2 high)\nfound 5 vulnerabilities\n", "added 100 packages in 5s, 5 vulnerabilities"),
        ] {
            let input = make_bash_json("npm install", &pad(log), "", 0);
            let result = compress(&input);
            assert!(result.was_compressed);
            let parsed: serde_json::Value = serde_json::from_str(&result.compressed).unwrap();
            assert_eq!(parsed["stdout"], format!("✅ npm install: {summary}"));
        }
    }

    // ── cargo build ──

    #[test]
    fn cargo_build_success() {
        let stderr = &pad("\
   Compiling libc v0.2.150
   Compiling cfg-if v1.0.0
   Compiling serde v1.0.193
   Compiling tokio v1.35.0
   Compiling myapp v0.1.0
    Finished dev [unoptimized + debuginfo] target(s) in 12.34s
");
        let input = make_bash_json("cargo build", "", stderr, 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ cargo build"));
        assert!(result.compressed.contains("5 crates"));
        assert!(result.compressed.contains("12.34s"));
    }

    // ── pip ──

    #[test]
    fn pip_install_success() {
        let stdout = &pad("\
Collecting requests
  Downloading requests-2.31.0-py3-none-any.whl (62 kB)
     ━━━━━━━━━━━━━━━━━━━━━━━━━━━━ 62.6/62.6 kB 3.2 MB/s eta 0:00:00
Collecting urllib3<3,>=1.21.1
  Using cached urllib3-2.1.0-py3-none-any.whl (104 kB)
Successfully installed certifi-2023.11.17 charset-normalizer-3.3.2 idna-3.6 requests-2.31.0 urllib3-2.1.0
");
        let input = make_bash_json("pip install requests", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ pip install"));
        assert!(result.compressed.contains("5 packages"));
    }

    // ── yarn ──

    #[test]
    fn yarn_install_success() {
        let stdout = &pad("\
yarn install v1.22.19
[1/4] Resolving packages...
[2/4] Fetching packages...
[3/4] Linking dependencies...
[4/4] Building fresh packages...
Done in 3.5s.
");
        let input = make_bash_json("yarn install", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅"));
        assert!(result.compressed.contains("3.5s"));
    }

    // ── Fallback ──

    #[test]
    fn failed_install_keeps_errors() {
        let stderr = &pad("\
npm ERR! code ERESOLVE
npm ERR! ERESOLVE unable to resolve dependency tree
npm ERR!
npm ERR! Could not resolve dependency:
npm ERR! peer react@\"^16.8.0\" from some-package@1.0.0
");
        let input = make_bash_json("npm install", "", stderr, 1);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("ERR!") || result.compressed.contains("ERESOLVE"));
    }

    // ── Go mod tests ──

    #[test]
    fn go_mod_download_success() {
        let stdout = &pad("\
go: downloading github.com/foo/bar v1.2.3
go: downloading github.com/baz/qux v0.5.0
go: downloading github.com/some/pkg v2.1.0
go: downloading golang.org/x/text v0.14.0
go: downloading golang.org/x/crypto v0.18.0
go: finding github.com/foo/bar v1.2.3
go: extracting github.com/foo/bar v1.2.3
");
        let input = make_bash_json("go mod download", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ go mod:"));
        assert!(result.compressed.contains("modules downloaded"));
    }

    #[test]
    fn go_get_success() {
        let stdout = &pad("\
go: downloading github.com/new/pkg v1.0.0
go: added github.com/new/pkg v1.0.0
go: added github.com/dep/one v0.3.0
go: added github.com/dep/two v0.7.1
");
        let input = make_bash_json("go get github.com/new/pkg", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅ go mod:"));
        assert!(result.compressed.contains("added"));
    }

    // ── Composer tests ──

    #[test]
    fn composer_install_success() {
        let stdout = &pad("\
Loading composer repositories with package information
Updating dependencies
  - Installing monolog/monolog (v3.5.0)
  - Installing symfony/console (v7.0.2)
  - Installing symfony/http-kernel (v7.0.2)
  - Installing laravel/framework (v11.0.0)
  - Loading from cache
  - Loading from cache
  Downloading (100%)
  Downloading (100%)
Generating optimized autoload files
Package manifest generated successfully.
");
        let input = make_bash_json("composer install", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result
            .compressed
            .contains("✅ composer: 4 packages installed"));
        assert!(result
            .compressed
            .contains("download/progress lines stripped"));
    }

    // ── Bundler tests ──

    #[test]
    fn bundle_install_success() {
        let stdout = &pad("\
Fetching gem metadata from https://rubygems.org/..........
Fetching rake 13.1.0
Installing rake 13.1.0
Fetching minitest 5.21.2
Installing minitest 5.21.2
Fetching concurrent-ruby 1.2.3
Installing concurrent-ruby 1.2.3
Fetching rails 7.1.3
Installing rails 7.1.3
Bundle complete! 42 Gemfile dependencies, 120 gems now installed.
");
        let input = make_bash_json("bundle install", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result
            .compressed
            .contains("✅ bundle: 42 dependencies, 120 gems installed"));
    }

    // ── Gradle deps tests ──

    #[test]
    fn gradle_dependencies_tree() {
        let stdout = &pad("\
+--- org.springframework.boot:spring-boot-starter:3.2.0
|    +--- org.springframework.boot:spring-boot:3.2.0
|    |    +--- org.springframework:spring-core:6.1.1
|    |    \\--- org.springframework:spring-context:6.1.1
|    \\--- org.springframework.boot:spring-boot-autoconfigure:3.2.0
+--- com.fasterxml.jackson.core:jackson-databind:2.16.0
\\--- org.projectlombok:lombok:1.18.30
");
        let input = make_bash_json("gradle dependencies", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("Gradle dependency tree:"));
        assert!(result.compressed.contains("entries"));
    }

    // ── dotnet restore tests ──

    #[test]
    fn dotnet_restore_success() {
        let stdout = &pad("\
  Determining projects to restore...
  Restored /src/MyApp/MyApp.csproj (in 1.23 s).
  Restored /src/MyLib/MyLib.csproj (in 0.45 s).
  Restored /src/Tests/Tests.csproj (in 0.67 s).
");
        let input = make_bash_json("dotnet restore", stdout, "", 0);
        let result = compress(&input);
        assert!(result.was_compressed);
        assert!(result
            .compressed
            .contains("✅ dotnet restore: 3 projects restored"));
    }
}
