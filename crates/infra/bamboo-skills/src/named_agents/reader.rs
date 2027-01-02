use std::ffi::{OsStr, OsString};
use std::path::Path;

use super::{NamedAgentDiagnosticCode as Code, NamedAgentLimits, ScanBudget};

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod supported {
    use bamboo_domain::unix_path::{open_absolute_directory, open_relative, visit_names};
    use std::fs::File;
    use std::io::{self, Read};
    use std::os::unix::ffi::OsStringExt;

    use super::*;

    pub(crate) struct AgentDirectory(File);

    impl AgentDirectory {
        pub(crate) fn open(data_root: &Path) -> Result<Option<Self>, Code> {
            let directory = open_absolute_directory(data_root)
                .map_err(|error| io_code(&error, Code::RootUnavailable))?;
            match open_relative(&directory, OsStr::new("agents"), true) {
                Ok(directory) => Ok(Some(Self(directory))),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(io_code(&error, Code::RootUnavailable)),
            }
        }

        pub(in crate::named_agents) fn candidates(
            &self,
            limits: NamedAgentLimits,
            budget: &mut ScanBudget,
        ) -> Result<Vec<OsString>, Code> {
            // fdopendir takes ownership of its fd; enumerate a duplicate of the
            // retained directory, never the configured path or /proc fd paths.
            let mut candidates = Vec::new();
            visit_names(&self.0, Code::ReadFailed, |name| {
                budget.entries += 1;
                if budget.entries > limits.max_scan_entries {
                    return Err(Code::ScanLimitExceeded);
                }
                if name.ends_with(b".md") {
                    candidates.push(OsString::from_vec(name.to_vec()));
                    budget.candidates += 1;
                    if budget.candidates > limits.max_candidates {
                        return Err(Code::CandidateLimitExceeded);
                    }
                }
                Ok(())
            })?;

            candidates.sort();
            Ok(candidates)
        }

        pub(crate) fn read(
            &self,
            name: &OsStr,
            max_bytes: usize,
            remaining_bytes: usize,
        ) -> Result<Vec<u8>, (Code, usize)> {
            let file = open_relative(&self.0, name, false)
                .map_err(|error| (io_code(&error, Code::ReadFailed), 0))?;
            let metadata = file.metadata().map_err(|_| (Code::ReadFailed, 0))?;
            if !metadata.is_file() {
                return Err((Code::NotRegularFile, 0));
            }
            if metadata.len() > max_bytes as u64 {
                return Err((Code::FileTooLarge, 0));
            }
            if metadata.len() > remaining_bytes as u64 {
                return Err((Code::AggregateLimitExceeded, 0));
            }
            read_content(file, max_bytes.min(remaining_bytes))
        }
    }

    pub(crate) fn read_content(mut file: File, max_bytes: usize) -> Result<Vec<u8>, (Code, usize)> {
        let mut bytes = Vec::new();
        // Read a bounded probe beyond the budget to detect growth after stat.
        file.by_ref()
            .take(max_bytes as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| (Code::ReadFailed, bytes.len()))?;
        Ok(bytes)
    }

    fn io_code(error: &io::Error, fallback: Code) -> Code {
        match error.raw_os_error() {
            Some(libc::ELOOP | libc::ENOTDIR) => Code::UnsafePath,
            Some(libc::EINVAL) => Code::PathEscape,
            _ => fallback,
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) use supported::AgentDirectory;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) struct AgentDirectory;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl AgentDirectory {
    pub(super) fn open(_: &Path) -> Result<Option<Self>, Code> {
        Err(Code::UnsupportedPlatform)
    }

    pub(super) fn candidates(
        &self,
        _: NamedAgentLimits,
        _: &mut ScanBudget,
    ) -> Result<Vec<OsString>, Code> {
        Err(Code::UnsupportedPlatform)
    }

    pub(super) fn read(&self, _: &OsStr, _: usize, _: usize) -> Result<Vec<u8>, (Code, usize)> {
        Err((Code::UnsupportedPlatform, 0))
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
pub(super) use supported::read_content;
