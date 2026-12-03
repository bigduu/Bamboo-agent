//! Bamboo's private policy compiler. Built inside the pinned codex-sandboxing crate.
//! No user command or inherited file descriptor is needed to prepare a policy.
use std::error::Error;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use codex_protocol::config_types::WindowsSandboxLevel;
use codex_protocol::models::PermissionProfile;
use codex_protocol::permissions::{
    FileSystemAccessMode, FileSystemPath, FileSystemSandboxEntry, FileSystemSandboxPolicy,
    FileSystemSpecialPath, NetworkSandboxPolicy,
};
use codex_sandboxing::{SandboxCommand, SandboxManager, SandboxTransformRequest, SandboxType};
use codex_utils_path_uri::PathUri;

fn canonical_directory(value: OsString) -> Result<PathBuf, Box<dyn Error>> {
    let path = PathBuf::from(value);
    if !path.is_absolute() || path.canonicalize()? != path || !path.is_dir() {
        return Err("expected an existing canonical directory".into());
    }
    Ok(path)
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    let [project, scratch] = args.as_slice() else {
        return Err("expected a project root and a task scratch directory".into());
    };
    let project = canonical_directory(project.clone())?;
    let scratch = canonical_directory(scratch.clone())?;
    if project.parent().is_none() || scratch.starts_with(&project) || project.starts_with(&scratch)
    {
        return Err("project and task scratch must be separate directories".into());
    }

    let cwd = PathUri::from_host_native_path(&project)?;
    let scratch = PathUri::from_host_native_path(&scratch)?;
    let file_system = FileSystemSandboxPolicy::restricted(vec![
        FileSystemSandboxEntry::new(
            FileSystemPath::Special {
                value: FileSystemSpecialPath::Minimal,
            },
            FileSystemAccessMode::Read,
        ),
        FileSystemSandboxEntry::new(cwd.clone().into(), FileSystemAccessMode::Write),
        FileSystemSandboxEntry::new(scratch.into(), FileSystemAccessMode::Write),
    ]);
    let permissions =
        PermissionProfile::from_runtime_permissions(&file_system, NetworkSandboxPolicy::Restricted);
    // This upstream profile includes the platform runtime but grants no implicit
    // shared /tmp or Applications roots. The process and filesystem use the same Seatbelt compiler.
    let request = SandboxManager::for_file_system_helpers().transform(SandboxTransformRequest {
        command: SandboxCommand {
            program: "/bin/sh".into(),
            args: Vec::new(),
            cwd: cwd.clone(),
            env: Default::default(),
            managed_network: None,
            additional_permissions: None,
        },
        permissions: &permissions,
        sandbox: SandboxType::MacosSeatbelt,
        enforce_managed_network: false,
        environment_id: None,
        network: None,
        sandbox_policy_cwd: &cwd,
        sandbox_exe: None,
        use_legacy_landlock: false,
        windows_sandbox_level: WindowsSandboxLevel::Disabled,
    })?;

    let [program, flag, profile, definitions @ .., separator, shell] = request.command.as_slice()
    else {
        return Err("unexpected upstream Seatbelt launch arguments".into());
    };
    if Path::new(program) != Path::new("/usr/bin/sandbox-exec")
        || flag != "-p"
        || separator != "--"
        || shell != "/bin/sh"
        || !definitions.iter().all(|arg| arg.starts_with("-D"))
    {
        return Err("unexpected upstream Seatbelt launch arguments".into());
    }
    println!(
        "{}",
        serde_json::json!({
            "codex_commit": env!("BAMBOO_CODEX_COMMIT"), "profile": profile, "definitions": definitions
        })
    );
    Ok(())
}
