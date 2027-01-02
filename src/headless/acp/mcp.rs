//! Only Host-owned declarations can become prompt-local MCP capabilities.
//! No client strings are forwarded to Command or persisted in the session.
use super::{invalid, workspace::Workspace, AppState, Error};
use agent_client_protocol::v1::schema::McpServer;
use bamboo_server::tools::ToolSurface;
use bamboo_tools::tools::read::ReadRoot;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

mod runtime;
pub(in crate::headless) use runtime::Turn;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    cwd: PathBuf,
    name: String,
    command: PathBuf,
    args: Vec<String>,
    env: Vec<Variable>,
    tools: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Variable {
    name: String,
    value: String,
}

pub(super) struct Grant {
    root: ReadRoot,
    command: PathBuf,
    executable: PathBuf,
    identity: Executable,
    name: String,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    tools: Vec<String>,
}

pub(super) type Policy = Vec<Arc<Grant>>;

fn denied() -> Error {
    invalid("ACP requires an exact Host --mcp-allowlist entry for this workspace and local stdio server")
}

fn token(name: &str) -> bool {
    !name.is_empty()
        && !name.contains("__")
        && !name.starts_with('_')
        && !name.ends_with('_')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn environment<'a>(
    pairs: impl Iterator<Item = (&'a String, &'a String)>,
) -> Option<BTreeMap<String, String>> {
    let mut values = BTreeMap::new();
    let mut keys = BTreeSet::new();
    for (key, value) in pairs {
        if key.is_empty()
            || key.contains(['=', '\0'])
            || value.contains('\0')
            || !keys.insert(key.to_ascii_uppercase())
        {
            return None;
        }
        values.insert(key.clone(), value.clone());
    }
    Some(values)
}

#[derive(PartialEq)]
struct Executable {
    device: u64,
    inode: u64,
    size: u64,
    modified: std::time::SystemTime,
}

fn executable(path: &Path) -> Option<Executable> {
    use cap_fs_ext::MetadataExt;
    let file = std::fs::File::open(path).ok()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if file.metadata().ok()?.permissions().mode() & 0o111 == 0 {
            return None;
        }
    }
    let metadata = cap_std::fs::Metadata::from_file(&file).ok()?;
    Some(Executable {
        device: metadata.dev(),
        inode: metadata.ino(),
        size: metadata.len(),
        modified: file.metadata().ok()?.modified().ok()?,
    })
}

impl Grant {
    fn alias(&self, name: &str) -> String {
        format!("acp__{}__{name}", self.name)
    }

    fn current(&self, state: &AppState, project: Option<&bamboo_domain::ProjectId>) -> bool {
        self.root.current()
            && super::workspace::owns(state, project, self.root.path())
            && self
                .command
                .canonicalize()
                .is_ok_and(|p| p == self.executable && p.is_file())
            && executable(&self.executable).as_ref() == Some(&self.identity)
            && !state.mcp_manager.list_servers().contains(&self.name)
            && state
                .config
                .try_read()
                .is_ok_and(|cfg| !cfg.mcp.servers.iter().any(|s| s.id == self.name))
            && self.tools.iter().all(|t| {
                !state
                    .tool_factory
                    .get(ToolSurface::Root)
                    .owns_exact_tool(&self.alias(t))
            })
    }
}

pub(super) fn load(path: Option<&Path>) -> Result<Policy, String> {
    let Some(path) = path else {
        return Ok(Vec::new());
    };
    let bad = || {
        "Invalid --mcp-allowlist, check the Host file, absolute paths and unique names".to_owned()
    };
    let file = std::fs::File::open(path).map_err(|_| bad())?;
    let meta = file.metadata().map_err(|_| bad())?;
    if !meta.is_file() || meta.len() > 256 * 1024 {
        return Err(bad());
    }
    let entries: Vec<Entry> =
        serde_json::from_reader(std::io::Read::take(file, 256 * 1024 + 1)).map_err(|_| bad())?;
    if entries.len() > 64 {
        return Err(bad());
    }
    let mut keys = BTreeSet::new();
    let mut grants = Vec::new();
    for entry in entries {
        let root = ReadRoot::open(&entry.cwd).map_err(|_| bad())?;
        if !token(&entry.name)
            || !keys.insert((root.identity(), entry.name.clone()))
            || !entry.command.is_absolute()
            || !entry.command.is_file()
            || entry.args.iter().any(|s| s.contains('\0'))
            || entry.tools.is_empty()
            || entry.tools.len() > 32
            || entry.tools.iter().collect::<BTreeSet<_>>().len() != entry.tools.len()
            || entry
                .tools
                .iter()
                .any(|t| !token(t) || t.len() + entry.name.len() + 7 > 64)
        {
            return Err(bad());
        }
        grants.push(Arc::new(Grant {
            root,
            name: entry.name,
            executable: entry.command.canonicalize().map_err(|_| bad())?,
            identity: executable(&entry.command).ok_or_else(bad)?,
            command: entry.command,
            args: entry.args,
            tools: entry.tools,
            env: environment(entry.env.iter().map(|v| (&v.name, &v.value))).ok_or_else(bad)?,
        }));
    }
    Ok(grants)
}

pub(super) fn select(
    endpoint: &super::Endpoint,
    workspace: &Workspace,
    servers: Vec<McpServer>,
) -> Result<Policy, Error> {
    let mut names = BTreeSet::new();
    let mut selected = Vec::new();
    for declaration in servers {
        let McpServer::Stdio(server) = declaration else {
            return Err(invalid(
                "ACP supports only Host-approved local stdio MCP servers",
            ));
        };
        let env = environment(server.env.iter().map(|v| (&v.name, &v.value))).ok_or_else(denied)?;
        let grant = endpoint
            .mcp
            .iter()
            .find(|grant| {
                grant.name == server.name
                    && grant.root.path() == workspace.root
                    && workspace.execution == workspace.root
                    && grant.command.as_os_str() == server.command.as_os_str()
                    && grant.args == server.args
                    && grant.env == env
            })
            .ok_or_else(denied)?;
        if !workspace.extra.is_empty()
            || !names.insert(server.name)
            || names.len() > 4
            || !grant.current(&endpoint.state, endpoint.args.project_id.as_ref())
        {
            return Err(denied());
        }
        selected.push(grant.clone());
    }
    Ok(selected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn host_file_rejects_ambiguous_grants_and_pins_the_program() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().canonicalize().unwrap();
        let file = dir.join("host.json");
        let tool = dir.join("fixture");
        let write = |content| {
            std::fs::write(&tool, content).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
        };
        write("initial");
        let rule = json!({"name":"fixture","cwd":dir,"command":tool,"args":[],"env":[], "tools":["lookup"]});
        let read = |rules: serde_json::Value| {
            std::fs::write(&file, rules.to_string()).unwrap();
            load(Some(&file))
        };
        assert!(load(None).unwrap().is_empty());
        assert!(read(json!([rule, rule])).is_err());
        for (field, value) in [
            ("command", json!("relative")),
            ("name", json!("bad__id")),
            ("url", json!("https://example.invalid")),
            (
                "env",
                json!([{"name":"TAG","value":"1"},{"name":"tag","value":"2"}]),
            ),
            ("tools", json!([])),
            ("tools", json!(["*"])),
            ("tools", json!(["lookup", "lookup"])),
        ] {
            let mut bad = rule.clone();
            bad[field] = value;
            assert!(read(json!([bad])).is_err());
        }
        let grant = read(json!([rule])).unwrap().pop().unwrap();
        assert!(executable(&tool).as_ref() == Some(&grant.identity));
        std::fs::rename(&tool, dir.join("original")).unwrap();
        write("changed");
        assert!(executable(&tool).as_ref() != Some(&grant.identity));
    }
}
