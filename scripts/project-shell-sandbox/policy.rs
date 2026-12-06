//! Bamboo's private helper built inside the pinned Codex workspace.
//! No user command or inherited file descriptor is needed to prepare a policy.
use std::error::Error;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

#[cfg(target_os = "macos")]
use codex_protocol::config_types::WindowsSandboxLevel;
use codex_protocol::models::PermissionProfile;
use codex_protocol::permissions::{
    FileSystemAccessMode, FileSystemPath, FileSystemSandboxEntry, FileSystemSandboxPolicy,
    FileSystemSpecialPath, NetworkSandboxPolicy,
};
#[cfg(target_os = "macos")]
use codex_sandboxing::{SandboxCommand, SandboxManager, SandboxTransformRequest, SandboxType};
#[cfg(target_os = "linux")]
use codex_utils_absolute_path::AbsolutePathBuf;
#[cfg(target_os = "macos")]
use codex_utils_path_uri::PathUri;

fn canonical_directory(value: OsString) -> Result<PathBuf, Box<dyn Error>> {
    let path = PathBuf::from(value);
    if !path.is_absolute() || path.canonicalize()? != path || !path.is_dir() {
        return Err("expected an existing canonical directory".into());
    }
    Ok(path)
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    #[cfg(target_os = "linux")]
    if args.next().as_deref() != Some(std::ffi::OsStr::new("compile")) {
        // Codex re-executes this same helper inside bubblewrap for seccomp.
        codex_linux_sandbox::run_main();
    }
    let (Some(project), Some(scratch), None) = (args.next(), args.next(), args.next()) else {
        return Err("expected a project root and a task scratch directory".into());
    };
    let project = canonical_directory(project)?;
    let scratch = canonical_directory(scratch)?;
    if project.parent().is_none() || scratch.starts_with(&project) || project.starts_with(&scratch)
    {
        return Err("project and task scratch must be separate directories".into());
    }

    println!("{}", compile(&project, &scratch)?);
    Ok(())
}

fn permission_profile(
    project: FileSystemPath,
    scratch: FileSystemPath,
    helper: Option<FileSystemPath>,
) -> PermissionProfile {
    let mut grants = vec![
        FileSystemSandboxEntry::new(
            FileSystemPath::Special {
                value: FileSystemSpecialPath::Minimal,
            },
            FileSystemAccessMode::Read,
        ),
        FileSystemSandboxEntry::new(project, FileSystemAccessMode::Write),
        FileSystemSandboxEntry::new(scratch, FileSystemAccessMode::Write),
    ];
    grants.extend(helper.map(|path| FileSystemSandboxEntry::new(path, FileSystemAccessMode::Read)));
    PermissionProfile::from_runtime_permissions(
        &FileSystemSandboxPolicy::restricted(grants),
        NetworkSandboxPolicy::Restricted,
    )
}

#[cfg(target_os = "linux")]
fn compile(project: &Path, scratch: &Path) -> Result<serde_json::Value, Box<dyn Error>> {
    let helper = std::env::current_exe()?.canonicalize()?;
    let profile = permission_profile(
        AbsolutePathBuf::try_from(project)?.into(),
        AbsolutePathBuf::try_from(scratch)?.into(),
        Some(AbsolutePathBuf::try_from(helper)?.into()),
    );
    Ok(serde_json::json!({
        "codex_commit": env!("BAMBOO_CODEX_COMMIT"),
        "permission_profile": serde_json::to_string(&profile)?,
    }))
}

#[cfg(target_os = "macos")]
fn compile(project: &Path, scratch: &Path) -> Result<serde_json::Value, Box<dyn Error>> {
    let cwd = PathUri::from_host_native_path(project)?;
    let scratch = PathUri::from_host_native_path(scratch)?;
    let permissions = permission_profile(cwd.clone().into(), scratch.into(), None);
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
    Ok(serde_json::json!({
        "codex_commit": env!("BAMBOO_CODEX_COMMIT"), "profile": profile, "definitions": definitions
    }))
}
