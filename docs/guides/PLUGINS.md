# How-to: install and trust plugins

A Bamboo **plugin** is a bundle of MCP servers, prompt presets, skills, and/or
workflows, installed as a unit and registered into a running `bamboo serve`
instance. [Nova](https://www.npmjs.com/package/@bigduu/nova) (macOS, Windows and Linux desktop
control) is the reference first-party plugin.

All `bamboo plugin` verbs are a thin CLI over `/api/v1/plugins` on a **running
server** — start `bamboo serve` first.

## Jiandu and Nova on demand

On supported systems, Bamboo starts with local plugins and checks signed
release metadata in the background once the Host is ready. A short CLI run
can finish before that check completes. With the default settings, startup
never downloads bundles, installs plugins or upgrades existing versions.

- **Jiandu** installs when the Host first needs it for an explicit `memory`
  operation or a manual Dream run. Prompt assembly, status checks and
  scheduled maintenance do not trigger installation. Standalone workers
  cannot install plugins on the Host's behalf.
- **Nova** installs on an explicit connection to the missing `nova` server.
  In a Root session, request Nova desktop access and approve
  `manage_mcp` with `{"action":"connect","id":"nova"}`. API clients can use
  `POST /api/v1/mcp/servers/nova/connect`. Check for `status: ready` and
  published tools before acting. On macOS, setup of Nova.app and OS
  permissions are separate steps. If the connector is installed but the
  service is unavailable, finish app setup and reconnect.

First use of each connector can take longer while Bamboo fetches and
verifies the package. Concurrent first requests for the same connector
share the installation. If a caller times out, check **Settings → Plugins**
before retrying. Bamboo preserves user-managed installations, untracked
directories, publisher revocations and existing MCP configuration. Removing
a plugin records the opt-out across restarts. Reinstall it explicitly to
clear that choice.

### Choose a startup policy

| `BAMBOO_PLUGIN_STARTUP` | Behavior |
| --- | --- |
| `on-demand` (default) | Check versions after startup and install only the requested missing plugin. Use Settings for updates. |
| `eager` | Automatically install and update. The one-shot CLI can query npm during local initialization, before session admission. Local services and missing installations share up to 10 seconds of waiting. |
| `background` | Automatically install and update in the background. The first turn may run before a plugin is ready. |
| `offline` | Skip automatic discovery and installation, including on first use. |

`BAMBOO_PLUGIN_OFFLINE=1` takes precedence over the startup policy.
Explicit plugin management remains available. On shutdown, Bamboo cancels
pending downloads and drains active installation transactions. The two
automatic modes retry missing plugins at the next startup.

Automatic upgrades require verified earlier versions. For Nova, the
original registration, MCP settings and desktop preset must be intact.
When moving to a desktop-only release, Bamboo removes the original disabled
`nova-chrome-devtools` entry and updates the preset in place. Use automatic
updates or the official `@bigduu/nova` npm package as the migration target.
An older URL installation needs a matching release receipt and verified
files. For example, Bamboo recognizes the 0.3.3 release URL, but a signature
alone on the 0.3.8 URL does not establish the old defaults.

A refused migration returns HTTP 409 with a fixed `error.code`. The optional
`connector.migration_block` on `GET /api/v1/plugins/nova/app` describes known
blockers for retiring the old sidecar. Bamboo checks again on update.

- `nova_official_source_required` — select the official npm target.
- `nova_registration_unverified` — back up your MCP settings and presets
  before removing the integration and reinstalling from the official npm
  package. Leave Nova.app installed.
- `nova_mcp_modified` or `nova_preset_modified` — save your edits and restore
  the original defaults first. Configure any browser debugging separately
  and keep the old DevTools entry disabled.

Nova 0.3.6 and later support Linux GNU x86_64 and ARM64 desktops. Run
Bamboo within the X11 or Wayland session with GTK 4.14+ installed. Discovery
requires a display environment and a GTK 4.14+ runtime with a versioned
library file in a standard system directory. The packaged MCP server runs directly. On Wayland,
enable AT-SPI for named controls and use the desktop portal to choose a
monitor for screenshots and input. A read-only grant still allows capture.

When the installed desktop prompt still matches the previous signed manifest,
Bamboo updates it in place, preserving its preset ID. The current Nova
server also provides guidance to the model when connected. For an instruction
such as “click Start, then Finish”, plan ahead by label and read the current UI
after each action. Verify the outcome and locate the next control before
acting again. For deferred tools use `discover_capabilities` with
`nova_desktop` and the aliases it returns. In a terminal, `nova live --stream`
can use the optional local MiniLM model for simple button matching.
For multi-step tasks Bamboo streams short button targets for local matching.
Both Live and `nova agent` require separate approvals for execution.

Use Bamboo's built-in `browser` first for web pages. Nova handles desktop
applications, window controls and native dialogs. Opening a separate browser
requires an explicit request.

Nova registers the `nova` desktop MCP server. Bamboo's managed host declines a non-immediate
planned update while MCP servers are configured, including Nova. The immediate
update path retains its own readiness checks.

### Check for updates

Use **Settings → Plugins** to check Nova and Jiandu independently. You can
close the confirmation dialog during an update or removal and keep working.
The action continues in the background. Check the installed version before
retrying an interrupted operation.

For CLI installation, first query the running server using
`GET /api/v1/plugins/official/{id}/release` with `nova` or `jiandu`. Set
`NOVA_VERSION` and `JIANDU_VERSION` below to their respective returned
`version` values. If a check fails, verify the configured registry and
publisher trust before retrying.

```bash
bamboo plugin install "npm:@bigduu/jiandu-plugin@$JIANDU_VERSION"
bamboo plugin install "npm:@bigduu/nova@$NOVA_VERSION"
bamboo plugin list --json
```

Starting with 0.3.8, Bamboo and the standalone CLI use the same
`@bigduu/nova` package. Bamboo verifies and stages its signed desktop
connector in the plugin directory without running the Node launcher or
modifying a global CLI installation. Earlier CLI versions lack the signed
connector. Existing verified `@bigduu/nova-plugin` installations can upgrade
in place when the original registration and defaults are intact.

Bamboo resolves each npm `latest` tag to a stable version and verifies the
publisher signature over its release metadata, the archive integrity,
the signed bundle, manifest and host executable. Earlier releases use frozen
digests for migration. No local Node installation or npm lifecycle scripts
are required. The installation record retains the registry label, package,
version, signed bundle digest, signer and any signed release metadata for
offline checks.

### Choose an npm source

In **Settings → Plugins → Plugin download source**, choose a source and save.
The setting applies to on-demand and automatic installs, manual installs and updates
of Nova and Jiandu on this Bamboo server. It leaves installed plugins in place.

On a cache miss, automatic mode compares the first 8 KiB of the same pinned archive across
npm, Tencent Cloud and [Alibaba Cloud (npmmirror)](https://developer.aliyun.com/mirror/npm). A mirror gets priority only after two
consistent, decisive wins. If a download stalls, fails or has the wrong
archive digest, Bamboo tries the remaining allowed npm sources. Choosing a
specific source disables probing and fallback. No mode falls back to GitHub.

To prioritize a direct mirror in automatic mode, set
`BAMBOO_PLUGIN_NPM_MIRROR=tencent` or `BAMBOO_PLUGIN_NPM_MIRROR=npmmirror`.
For archive downloads Bamboo skips speed probes, tries that mirror first,
then the other allowed mirror and finally npm. The host allowlist and fixed
source settings still apply. Automatic version discovery continues to check
registry metadata, including npm, so a stale mirror cannot hide an update.
Use a fixed source to constrain both kinds of requests.

For a headless server, set `plugin_trust.npm_source` in `tools-skills.json`.
Use `{"source":"auto"}` (default), `{"source":"npm"}`, `{"source":"tencent"}`,
`{"source":"npmmirror"}` or `{"source":"custom","registry":"https://example.org/npm"}`.
Use an HTTPS base URL without credentials, query parameters or a fragment.
Bamboo accepts `{"source":"aliyun"}` as an alias for `{"source":"npmmirror"}`.
Both use `https://registry.npmmirror.com` and share a single automatic probe
per round. Only this built-in route can redirect to the matching CDN archive.
If a mirror has not synced the pinned version, switch to automatic mode to try
other registries without changing versions.

### Reuse official plugin downloads

Bamboo keeps one compressed archive per plugin and built-in source under
`bamboo/official-npm-v1` in the user's OS cache directory. For disposable
homes, set `BAMBOO_PLUGIN_CACHE_DIR` to the same private absolute directory
in each process. Bamboo creates `official-npm-v1` there. An empty or relative
override disables disk caching. Custom registries bypass the cache.

Processes coordinate downloads for each plugin with a file lock and publish
complete archives by atomic replacement. Every reuse requires a current
allowed source and a match against the expected archive digest. Installation
still checks the publisher signature, manifest and executable. Profiles keep
separate installations and local state. An unavailable cache falls back to
normal downloads. Delete the cache between runs to reclaim disk space.

For tasks that need neither plugin, `BAMBOO_PLUGIN_OFFLINE=1` skips automatic
discovery and installation entirely. Background startup can still download
both packages.

An explicit host allowlist must include the canonical package paths for the
plugins you want, plus the corresponding paths on any mirrors you allow.
For example, to use npm and Tencent Cloud for both plugins, include these
entries in `plugin_trust.trusted_hosts`.

- `registry.npmjs.org/@bigduu/jiandu-plugin/-/`
- `registry.npmjs.org/@bigduu/nova/-/`
- `mirrors.cloud.tencent.com/npm/@bigduu/jiandu-plugin/-/`
- `mirrors.cloud.tencent.com/npm/@bigduu/nova/-/`

Previous unmodified default host lists also permit these signed packages
without rewriting settings. Each plugin still requires its own trusted publisher. Older installations retain their original
source checks until updated. Generic URL installation remains available.

Nova supports macOS, Windows x64 and GNU/Linux x64 and ARM64 desktops. See [Nova.app setup](#novaapp-setup)
for separate macOS permission and application setup.

## Install

```bash
# From a local directory (development)
bamboo plugin install ./my-plugin

# From a packaged archive
bamboo plugin install ./my-plugin.tar.gz

# Official plugins using versions from Check for updates
bamboo plugin install "npm:@bigduu/nova@$NOVA_VERSION"
bamboo plugin install "npm:@bigduu/jiandu-plugin@$JIANDU_VERSION"
```

`install` fails if the plugin id is already installed — use [`update`](#list-update-remove)
for that. Local sources (`local_dir`/`local_archive`) install unconditionally;
`url` sources go through the trust model below.

## Install from npm

```bash
# Install one exact version from npm; the package directory
# (~/.bamboo/plugins/node_modules/<package>) becomes the plugin directory
bamboo plugin install npm:@scope/plugin-name@1.2.3

# Upgrade an npm-installed plugin to another exact version
bamboo plugin update plugin-name npm:@scope/plugin-name@1.3.0
```

Other npm installs share one project at `~/.bamboo/plugins/` (`package.json` pins
exact versions, `package-lock.json` pins integrity). Bamboo runs
`npm install --save-exact --ignore-scripts --no-audit --no-fund`, so npm
lifecycle scripts never execute. The package must carry its manifest as
`plugin.json` at the package root; the `plugin.json` version must equal the
package version. URL trust flags (`--sha256`, `--allow-*`, `--insecure`) do not
apply to npm sources — npm integrity and the lockfile protect the bytes.

## Trust model for `url` sources

A plugin fetched from a URL is checked against **three independent, stacked
layers**, secure by default:

1. **Host allowlist** — the URL's host+path must match an entry in
   `plugin_trust.trusted_hosts` unless you pass `--allow-untrusted-host`.
   The defaults cover `github.com/bigduu/` and the two package paths above.
2. **Signature** — the bundle's `<url>.sig` must verify against an effective
   publisher key (the selected defaults/custom keys minus revocations) unless
   you pass `--allow-unsigned`.
3. **Checksum** — `--sha256 <hex>` pins the downloaded bundle. Without it, a
   `url` install is refused unless you pass `--allow-unverified` — **or** the
   bundle already passed layer 2 (a verified signature is a stronger
   guarantee than a hand-pasted checksum, so it satisfies this layer on its
   own).

For other sources, review any missing trust checks before using explicit
opt-outs.

```bash
# Untrusted host, but you pin the checksum and trust the host itself
bamboo plugin install https://example.com/my-plugin.tar.gz \
  --sha256 3a7bd3e2360a3d29eea436fcfb7e44c735d117c42d1c1835420b6b9942dd4f1 \
  --allow-untrusted-host --allow-unsigned

# Fully untrusted source, accepting the risk explicitly
bamboo plugin install https://example.com/my-plugin.tar.gz \
  --allow-untrusted-host --allow-unsigned --allow-unverified

# Shorthand for all three flags together (dev / self-hosted setups only)
bamboo plugin install https://example.com/my-plugin.tar.gz --insecure
```

`--insecure` only turns OFF checks you didn't opt into — a `--sha256` passed
alongside it is still verified (a mismatch still refuses the install). Every
insecure install is logged with a prominent warning and recorded in
provenance, visible via `bamboo plugin list --json`.

For a private/dev instance that never wants to pass flags at all, there's a
persistent config-level equivalent:

```bash
bamboo config set plugin_trust.enforcement off
```

This makes every `url` install/update behave as if `--insecure` were passed,
with no per-install flag needed. It's an explicit opt-in (`enforcement`
defaults to `"strict"`) and the server logs a startup warning while it's set.

## Publisher defaults, custom lists and revocations

The `tools-skills` section owns `plugin_trust`. Fresh configurations, or old
policies without a `trusted_keys` field, use `publisher_mode: "follow_defaults"`.
This follows the reviewed official publisher catalog shipped with Bamboo,
including catalog updates in later application versions. `trusted_keys` stores
additional custom keys, rather than a saved copy of that catalog.

Every legacy policy with a serialized `trusted_keys` field stays
`publisher_mode: "explicit"`, including an empty list and a list that happens to
equal an earlier default. Its intent cannot be inferred from its values. No
upgrade silently adds Jiandu to an existing explicit list.

Switching to explicit mode snapshots the current effective keys. Switching back
to defaults preserves custom keys and removes copies of current official keys
from the additional list. Both transitions retain `revoked_publishers`:
stable publisher IDs mapped to captured denied `algorithm:public_key`
identities. A revoked ID blocks future catalog keys for that publisher; captured
identities keep retired keys blocked, including duplicates with another label.
Unknown future deny records are retained and can only deny authority.

CLI list-only edits select explicit mode (`plugin_trust.trusted_keys []` denies
all publisher keys). Compatibility PATCH and typed section PUT preserve omitted
revocation records; an omitted policy and tools/skills reset preserve all current
publisher decisions. Null lists/modes and unknown modes are rejected. Invalid
section reloads retain the existing last-known-good policy.

`GET /api/v1/plugins/publishers` observes one healthy policy revision, its mode,
enforcement, custom-key count and shipped publishers with effective trusted and
revoked status. `POST` to the same route accepts exactly:

```json
{
  "expected_revision": 7,
  "expected_publishers": { "publisher-id": "ed25519:reviewed-public-key" },
  "change": { "type": "revoke", "publisher_id": "jiandu" }
}
```

Construct `expected_publishers` from **every** publisher in the reviewed GET;
the complete ID/key map must match the shipped catalog. Other changes are
`{"type":"trust","publisher_id":"jiandu"}` and
`{"type":"set_mode","publisher_mode":"follow_defaults"}` (or `"explicit"`).
Stale revisions return 409, and changed catalog identities or unknown publishers
return 400. The existing tools-skills CAS writer owns persistence and runtime
publication; no separate policy writer or migration journal is introduced.
Trust explicitly clears that publisher's revocation and adopts its current
reviewed key. The fixed Jiandu adoption route below performs the same restoration.

Neither policy changes nor trust adoption install a connector, change source
hosts/enforcement or stop existing MCP processes. Revocation applies to future
signature verification, installation and Jiandu host requests. The pre-existing explicit generic
signature bypasses still apply; official setup/install paths remain strict.
Clients reconcile even an uncertain POST with a fresh GET instead of retrying.

## Jiandu memory plugin

Bamboo reads and writes memory only through the installed Jiandu plugin.
The private `host-v1` stdio connection keeps maintenance, Dream and feedback
operations separate from tools exposed to the model. Each request uses the
host's Project and Section binding. The data root defaults to `~/.jiandu`
and can be selected with an absolute `BAMBOO_JIANDU_DATA_DIR`. If verification
fails, memory is unavailable. Bamboo never searches PATH for a replacement.
The plugin can also serve external MCP clients using that same root.

For local debug tests, run `python3 scripts/install-jiandu-test-plugin.py`
with OpenSSL 3 available and set `BAMBOO_TEST_JIANDU_PLUGIN` to the absolute
path printed by the script. Set `BAMBOO_PLUGIN_OFFLINE=1` while running tests.
The fixture must match the reviewed executable digest.

`GET /api/v1/plugins/jiandu/setup` is passive. It reports the **server process**
OS/architecture and runtime glibc compatibility, publisher/source trust, accepted
immutable release, installed state, and optional `external_client` configuration.
The producer supports macOS x86_64/aarch64, Windows x86_64, and Linux x86_64 with
glibc 2.35 or newer. Unknown hosts and unavailable artifacts stay unavailable.

Existing serialized publisher lists are preserved on upgrade, including empty
and custom lists. When the reviewed Jiandu key is absent, setup can advertise
`trust_action` with the official Ed25519 publisher identity and the observed
`tools-skills` configuration revision. Missing/unhealthy configuration authority,
restricted source hosts, unsupported hosts and unavailable artifacts cannot
authorize this action. Reading setup never adds trust.

After explicitly reviewing the publisher, send
`POST /api/v1/plugins/official/jiandu/trust` with exactly
`{"expected_revision": <observed revision>, "expected_public_key": "<displayed key>"}`.
The key must match the program's reviewed Jiandu key. The existing revisioned
configuration writer appends only that key, preserves source restrictions,
enforcement and all other settings, and publishes the committed configuration
to the running server. A stale revision returns 409; caller-supplied keys, URLs
or bypass flags are rejected. An already trusted key at the current revision is
a no-op. This action does not install the connector or touch the memory store.
After success or an uncertain response, read setup again before deciding whether
installation is available. Do not automatically retry the POST. Older services
without this advertised capability require a server update or explicit server
configuration through their supported settings authority.

`POST /api/v1/plugins/official/jiandu/install` accepts `{}` or a JSON object with
the expected `version`. A changed target returns HTTP 409. The server
selects the signed stable release, requires the Jiandu publisher key,
and uses the existing installer with strict trust, even if generic manual plugin
enforcement was switched off. It does not add a key to a custom trust list or
accept caller URLs, paths, commands or bypass flags.

Setup is a passive read. Use the release endpoint above for updates. For a new npm
installation, `release.manifest_url` identifies the registry tarball and
`release.sha256` pins its signed inner bundle. Older URL installations retain
their original URL and bundle digest.

A verified legacy installation keeps its external MCP configuration during
the upgrade. The connector command path and memory root stay the same.

Only a completed, verified managed installation exposes `external_client`:
an absolute `command` and `args: ["--data-dir", "<active canonical root>"]`.
The root comes from the running MemoryStore, including an explicitly selected
root. The server checks provenance, exact manifest/executable digests and managed
paths before export. Incomplete, tampered, symlinked or untrusted installations
do not provide a command. Do not add an `mcp` subcommand or fabricate Project or
Session identities; those identities are authorized by the external MCP host.

Wrap that object as `{"mcpServers":{"jiandu": <external_client>}}` for clients
using that configuration shape. Removal uses the existing plugin delete action;
it removes the connector without deleting canonical memory.

The active memory root must be outside the managed `plugins/jiandu` directory.
Setup and installation refuse an equal or nested root with
`memory_root_overlaps_plugin`; paths that cannot be resolved safely report
`memory_root_unavailable`. Existing filesystem aliases are resolved without
creating a store. If a later server selects a root inside an installed Jiandu
connector, removal also refuses before changing capabilities, provenance or
files. Select an independent memory root before retrying; this check never moves
memory automatically. Sibling directories and a shared ancestor do not count
as an overlapping memory root.
On macOS, missing path components with only ASCII case differences are treated
as potentially overlapping until their real filesystem identity is established.

## Nova.app setup

`GET /api/v1/plugins/nova/app` passively reports host support, the verified
connector, its structured app-setup capability, the app report and installation
availability. macOS Apple Silicon and Intel use the separate app. Windows uses
the packaged MCP server directly (`app_not_required`); Linux is unsupported.
The server never searches `PATH` or launches an app while inspecting status.

Only an installed official connector with accepted source, publisher trust,
manifest and executable digests can run `app status`. A known older connector
that actually rejects the app command reports `legacy_cli_unavailable`.
Malformed output, process failure and timeout report `invalid_report`,
`status_failed` and `status_timeout` respectively, with no inferred app state.
`app.success: true` with `app.state: "missing"` means the query succeeded.
Neither an installed app nor an MCP connection proves privacy permissions;
`desktop_readiness` remains `not_tested`.

### Accepted release receipts

New connectors carry their publisher-signed receipt in the installation
record. The following rules describe older receipts in `official-nova.json`.
A producer can re-cut a release under the same version (Nova `v0.3.1` was
republished on 2026-10-25 with different bytes), and every already-verified
installation keeps the digests of the bytes it originally fetched. The receipt is
therefore selected from the install record's own pinned bundle digest, never from
the version alone: accepting a newer receipt must not invalidate an existing
install, and an older install must not be validated against newer manifest and
executable digests.

An installation whose pinned digest no receipt describes stays unverified rather
than borrowing an unrelated same-version receipt. When the catalog holds exactly
one receipt for that version it is still used, so the normal digest check reports
the mismatch itself instead of the connector silently disappearing.

A receipt must describe immutable bytes. If the published archive no longer
matches the accepted `sha256`, installation fails closed with
`archive_checksum_mismatch` and installs nothing; the app `artifact.sha256` lives
in the same catalog and needs the same treatment. Publish changes under a new version
so installed copies remain verifiable.

`POST /api/v1/plugins/nova/app/install` is an explicit user action. Send `{}` or
the exact `artifact_id` returned by the current status response. The server
selects the immutable reviewed release archive, downloads it into a private
bounded temporary directory, verifies SHA-256 and runs only the verified
package-owned CLI:

```text
<absolute managed nova> app install --archive <private zip> --sha256 <accepted hash> --local-sign
```

Caller commands, paths, URLs, destination, force and trust-bypass flags are
rejected. Existing apps are not overwritten. Managed bytes, trust and passive
app status are checked again after download. Success requires a fresh structured
status confirming the matching version, local self signature and connector
compatibility. A lost HTTP response does not cancel the bounded owned operation;
refresh status before retrying.

Nova's verified installer automatically signs the staged development build on
the Mac running Bamboo. On update, Bamboo signs the staged Nova executable
and then the outer bundle. After the launch check, grant Nova
Accessibility and Screen Recording permissions. You may need to grant them
again after an update.

`desktop_server_id` is returned only when the installed manifest, registration
record and live configuration prove the exact desktop `nova` stdio command and
`["mcp"]` arguments. Reconnect only that returned ID when the user requests it.
An unpublished or unaccepted archive leaves installation unavailable.

## Local signing for macOS desktop apps

Bamboo automatically applies an ad-hoc signature to verified development
builds of Jiandu.app and Nova.app during explicit installation and updates.
For Jiandu, `GET /api/v1/plugins/jiandu/setup` reports
`desktop.local_signing` on supported hosts. Earlier hosts may omit this
field and retain the publisher's original ad-hoc signature.

Bamboo checks the archive digest, expected file layout, original signatures,
version and identities before signing in a private staging directory.
It signs Jiandu's bundled helper first, then the application, and verifies
the signed result for Apple silicon and Intel before publishing it.
A local signing failure leaves the existing installation in place.
Changing the npm integration alone never signs a desktop app.

Local signing uses no keychain identity. It does not grant permissions,
change system trust, or provide Apple notarization. macOS may still block
an app. If macOS reports damage, verify the source and obtain a fresh
official package before trying again.

## Checking desktop startup and recovering a failed launch

An explicit Nova or Jiandu desktop install or update also opens the app on
the Mac running Bamboo. This applies to older clients sending the same POST.
Status reads and npm changes never start an app. Updated clients can check
`launch_verification` on Nova's setup or Jiandu's `desktop` report before
asking the user to proceed.

Bamboo validates the installed bundle and requests its exact path through
LaunchServices. Success requires the same main process at that path to remain
alive for 1.5 seconds. A helper, a backup copy or a successful handoff alone
cannot confirm startup. This does not check window contents, MCP or privacy
permissions. Only a successful desktop POST carries `launch_result` at the
same level as the capability flag.

* `opened` confirms the first attempt. `repaired` confirms a fresh staging,
  local signing and second launch from the same digest-checked archive.
* A definite rejection or observed early exit with no remaining process
  allows one repair. Bamboo checks the destination and trust again before
  replacing anything. A second failure leaves the first install available
  for inspection (`launch_failed`) or restores the original update target
  (`launch_rolled_back`).
* `launch_unconfirmed` indicates uncertainty, for example a timeout or a
  different running copy. Bamboo does not kill processes or replay a pending
  launch. If an update is already in flight it can retain the previous app
  in a private `.bamboo-desktop-update-*` directory beside the live app.
  Check the running copy and refresh status before taking further action.
  A security block requires attention on the host Mac.

## Manifest compatibility

`plugin.json` may carry `schema_version`; an omitted value means `1`. This host
rejects any other schema version (`400`) instead of reading a manifest whose
fields it does not know.

`bamboo_min_version`, when present, is enforced against the running build:
an install or update from a host older than the declared minimum is refused
with `422`, and a plugin that becomes incompatible after a downgrade is not
started by the boot reconcile. A local development build reports version
`0.0.0`, so it refuses any plugin that declares a minimum version; release
builds compare against their date-based release version.

## List, update, remove

```bash
# What's installed — id, version, status, registered capability counts, source
bamboo plugin list
bamboo plugin list --json

# Upgrade an installed plugin to a new version (same source/trust flags as install)
bamboo plugin update nova "npm:@bigduu/nova@$NOVA_VERSION"
bamboo plugin update jiandu "npm:@bigduu/jiandu-plugin@$JIANDU_VERSION"

# Uninstall — stops/removes its registered MCP servers and prompt presets,
# then deletes its plugin directory (including in-place skills/workflows).
# Confirms unless --yes.
bamboo plugin remove nova
```

`update` drops capabilities the new version no longer declares before
registering the new set — nothing from the old version lingers after an
upgrade that removes a capability.

### When another process is modifying plugins

If Bamboo reports `Another Bamboo process is modifying plugins`, wait for the
other install, update or removal to finish. Check `bamboo plugin list` before
retrying. Keep the shared `.plugin-mutation.lock` file in the data directory.
It remains there between operations. Its presence alone does not indicate
an active writer. Removing it could allow two processes to lock different
files and modify the same registry concurrently.

### Inspect retained bundles

Use `bamboo plugin retained` on the machine that stores the plugins. Run it
between installations, ideally with the Host stopped. On Windows an open
directory handle can prevent a concurrent rename. This local command needs
no server and never deletes or moves files.

```bash
bamboo plugin retained
bamboo plugin retained --data-dir /path/to/bamboo-data --json
```

`plugin list` reports installed plugins. The offline report examines only
transaction directories under `plugins/`. An upgrade can leave a retired
version. A refused install may leave a candidate or rejected staging
directory. Backups and rollback directories may be needed for recovery.
Staging may still be active. A name or plugin ID hint alone cannot prove
ownership or a transaction outcome. Preserve these entries for recovery.

The report counts logical file bytes, including each hard-linked name.
It excludes disk allocation overhead. Only fully measured rows contribute
to the total. A null size means the entry could not be verified, changed
during inspection or exceeded a scan limit. A scan marked `complete: false`
is partial. Check the row statuses and the unrecognized name count.
The command checks at most 4,096 top-level names and reports up to 512
matching entries, with a shared budget of 65,536 descendants and a depth
limit of 32. It reads directory metadata only. Concurrent changes to file
contents can affect the observed sizes.

A malformed or non-UTF-8 plugin manifest returns HTTP 400. Correct the
bundle before retrying. Repeated submissions can leave additional rejected
staging directories.

## After installing

A plugin's registered MCP servers/prompt presets/skills/workflows are live
immediately — no restart needed. Skills and legacy workflow markdown are
discovered in place under the plugin directory; workflow files are never copied
into `~/.bamboo/workflows`. Check registered shared capabilities with
`bamboo plugin list --json` (the `registered.mcp_server_ids`, `preset_ids`, and
`skill_dirs` fields), or `bamboo mcp status` for MCP servers specifically.
`workflow_filenames` is retained only to clean provenance written by older
installers and is empty for new installs.

## ToolEvent sink example

[`examples/tool-event-recorder`](../../examples/tool-event-recorder/README.md)
is an independently buildable native service/plugin that consumes only the
public ToolEvent protocol. It includes the generated JSON schema, a
metadata-only golden event, cross-platform bundle layout, explicit permission
upgrade guidance, delivery guarantees and limits, and lifecycle diagnostics.
