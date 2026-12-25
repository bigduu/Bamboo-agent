//! Normalize only complete, flat libtest and Node TAP transcripts. Diagnostic
//! bodies are discarded, never interpreted as additional test results.
use super::{hash, RepairRunner, Suite};

pub(super) fn parse(output: &str, code: i32, runner: RepairRunner) -> Option<Suite> {
    let mut suite = Suite {
        package: hash(runner.command()),
        results: Default::default(),
        failure: None,
    };
    let failure_code = match runner {
        RepairRunner::Rust => {
            rust(output, &mut suite)?;
            101
        }
        RepairRunner::Typescript => {
            tap(output, &mut suite)?;
            1
        }
        RepairRunner::Go => return None,
    };
    (suite.results.len() >= 2
        && code
            == if suite.failure.is_some() {
                failure_code
            } else {
                0
            })
    .then_some(suite)
}

fn record(suite: &mut Suite, name: &str, passed: bool) -> Option<()> {
    if name.is_empty()
        || name.len() > 256
        || name.trim() != name
        || name.contains('#')
        || name.chars().any(char::is_control)
        || suite.results.len() >= 512
    {
        return None;
    }
    let key = hash(name);
    if suite.results.insert(key, passed).is_some()
        || (!passed && suite.failure.replace(key).is_some())
    {
        return None;
    }
    Some(())
}

fn rust(output: &str, suite: &mut Suite) -> Option<()> {
    let mut lines = output.lines().filter(|s| !s.is_empty());
    let count: usize = lines
        .next()?
        .strip_prefix("running ")?
        .strip_suffix(" tests")?
        .parse()
        .ok()?;
    let mut failure = None;
    for _ in 0..count {
        let (name, status) = lines.next()?.strip_prefix("test ")?.split_once(" ... ")?;
        match status {
            "ok" => record(suite, name, true)?,
            "FAILED" => {
                record(suite, name, false)?;
                failure = Some(name);
            }
            _ => return None,
        }
    }
    if let Some(name) = failure {
        if lines.next()? != "failures:" || lines.next()? != format!("---- {name} stdout ----") {
            return None;
        }
        loop {
            let diagnostic = lines.next()?;
            if diagnostic == "failures:" {
                break;
            }
            if ["test ", "running ", "---- "]
                .iter()
                .any(|s| diagnostic.starts_with(s))
            {
                return None;
            }
        }
        if lines.next()? != format!("    {name}") {
            return None;
        }
    }
    let failed = usize::from(failure.is_some());
    let status = if failed == 1 { "FAILED" } else { "ok" };
    let summary = format!("test result: {status}. {} passed; {failed} failed; 0 ignored; 0 measured; 0 filtered out; finished in ",count-failed);
    duration(lines.next()?.strip_prefix(&summary)?.strip_suffix('s')?)?;
    if failed == 1 && lines.next()? != "error: test failed, to rerun pass `--test regression`" {
        return None;
    }
    lines.next().is_none().then_some(())
}

fn duration(value: &str) -> Option<()> {
    let elapsed = value.parse::<f64>().ok()?;
    (elapsed.is_finite() && elapsed >= 0.).then_some(())
}

fn tap(output: &str, suite: &mut Suite) -> Option<()> {
    let mut lines = output.lines().peekable();
    if lines.next()? != "TAP version 13" {
        return None;
    }
    while let Some(name) = lines.peek()?.strip_prefix("# Subtest: ") {
        lines.next()?;
        let index = suite.results.len() + 1;
        let result = lines.next()?;
        let passed = result == format!("ok {index} - {name}");
        if (!passed && result != format!("not ok {index} - {name}")) || lines.next()? != "  ---" {
            return None;
        }
        record(suite, name, passed)?;
        duration(lines.next()?.strip_prefix("  duration_ms: ")?)?;
        if lines.next()? != "  type: 'test'" {
            return None;
        }
        if !passed {
            if !lines.next()?.contains("/regression.test.ts:")
                || lines.next()? != "  failureType: 'testCodeFailure'"
            {
                return None;
            }
            let mut assertion = false;
            while *lines.peek()? != "  ..." {
                let diagnostic = lines.next()?.strip_prefix("  ")?;
                assertion |= diagnostic == "code: 'ERR_ASSERTION'";
            }
            if !assertion {
                return None;
            }
        }
        if lines.next()? != "  ..." {
            return None;
        }
    }
    let total = suite.results.len();
    let failed = usize::from(suite.failure.is_some());
    let pass = total - failed;
    let summary = format!("1..{total}\n# tests {total}\n# suites 0\n# pass {pass}\n# fail {failed}\n# cancelled 0\n# skipped 0\n# todo 0");
    for expected in summary.lines() {
        if lines.next()? != expected {
            return None;
        }
    }
    duration(lines.next()?.strip_prefix("# duration_ms ")?)?;
    lines.next().is_none().then_some(())
}
