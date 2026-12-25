# Configuration application diagnostics

## Edit a settings file

Start Bamboo once to migrate existing settings. In the Bamboo data directory
(default `~/.bamboo`), these files contain plain JSON. Edit the values directly
and preserve each file's shape, including arrays such as `model_limits.json`.

| Settings | Files |
| --- | --- |
| Providers and models | `providers.json`, `model-policy.json`, `model_limits.json` |
| General and agent settings | `core.json`, `memory.json`, `hooks.json`, `tools-skills.json`, `subagents.json` |
| Integrations and environment | `mcp.json`, `notifications.json`, `connect.json`, `env.json` |
| Network and access policy | `cluster-fabric.json`, `access-control.json` |

In `providers.json`, find the instance by ID under `provider_instances`.
You can change its `label`, `base_url` or `model`. Keep the model in the
instance's allowed runtime models. `default_provider_instance` selects the
default instance. Keep IDs and `credential_ref` values intact. Use the
settings UI for keys, tokens, access changes and operations that create or
delete credentials. Bamboo manages encrypted credentials separately in
`credentials.json`. Never paste a key into a settings file.

When a provider has a stored key, changing the path on the same origin
keeps that key. To change protocol, host or port, edit the address and
enter a replacement key together in Settings. A file edit that would send
an existing key to a different origin fails validation. Restore the previous
address in the file before saving the new address and key in Settings.

On upgrade Bamboo converts valid legacy files with `schema_version`,
`revision` and `data` to the contents of `data`. Leave hidden files such
as `.providers.json.state` alone. They store a digest and an internal counter for
concurrent writers. The provider state also stores hashes that bind saved
credentials to their destinations. Back up the complete data directory before downgrading
and use a pre-upgrade backup with older versions.

### Diagnose a restored or damaged settings file

A plain section can have a revisioned `.bak` alongside it. That is the normal
backup format. An older reader may inspect a matching section but cannot use
an old backup or a revision-zero write to replace the managed file. Restore
the plain file through the current Host and leave the hidden state in place.
When valid contents change, the Host records a new revision, logs the old
and new digests and emits the existing configuration change event. If a live
Host sees a reused or decreasing revision it retains its last good snapshot
and reports the conflict as invalid.

A syntax error can produce a `.corrupt.<uuid>` copy. The source stays in place.
Check the warning for the filename, process ID, parse location, digest and any
known revision. Identical damage reuses the copy. Schema and validation errors
do not create those copies. A backup selection or a repair produces a separate
warning. Removal warnings count missing object entries and reductions in list
length when a comparison snapshot exists. They omit entry names and values.

For example, change `auto_dream_interval_secs` in `memory.json` to `3600`
and save. If the file contains `null`, replace that value with
`{"auto_dream_interval_secs":3600}`. Bamboo reloads valid changes while
running and reads offline edits on startup. A running process retains its
last valid settings during a malformed edit. Correct the file and save again.
Some consumers read settings only at startup, as described below.

## Save from an editor

`PATCH /api/v1/bamboo/config/sections/memory` accepts the original values
and desired values of the fields the editor changed. For example,
`{"base":{"auto_dream_enabled":true},"changes":{"auto_dream_enabled":false}}`
leaves the interval alone. Use `null` for an absent original value. Objects
merge recursively. Arrays are replaced as one field. If another writer
changed the same field, review the current value after HTTP 409. Legacy
whole-section PUT requests still require their revision precondition.

The provider editor sends only changed fields to
`PUT /api/v1/bamboo/settings/provider-instances/{id}`. For example,
`{"base":{"type":"openai","label":"Team"},"label":"Team East"}` changes a
label and preserves an independent edit to the URL. Concurrent edits to the
same field return HTTP 409. Keep secrets out of `base`. Provider and other
credential-backed edits use their dedicated endpoints.

## Runtime application

`GET /api/v1/bamboo/config/live-health` retains its existing `providers` and
`mcp` health objects and adds a secret-free `application` object. Health reports
input validation and last-known-good recovery. Application receipts report the
configuration actually used by a runtime consumer.

Provider and MCP report successful runtime publications. Connect records the
platform configuration used when the Host starts, including project mappings.
A later change to those inputs reports `pending_restart` and retains the boot
receipt. The listener, background memory cadence and broker/cluster continue
to report `unknown` until their startup inputs can be observed.

Run defaults, tool filters, auxiliary models and notification sinks report
`ready_for_next_use` when their desired settings match live Config. Their
`published_dependencies` identify the configuration available to the next
run, round or event. Their `applied_dependencies` and `last_applied_at`
stay empty. A desired change awaiting publication reports `pending_apply`. Model-reader readiness describes the published model selectors. Provider initialization has its own receipt. A published credential revision appears only when that revision and its materialized inputs agree.

`application.source` is `process_observed_facade`. Section revisions identify
the effective snapshots observed by this process, including retained LKG. An
external edit can still be waiting for the existing watcher; a GET does not
promise a fresh disk read or promote an applied receipt.

A successful provider registry and default-client publication records the
provider client inputs, effective Core proxy inputs and keyword masking. This
is local client initialization, not proof that a remote endpoint accepts a
request. A partial registry reports `unknown`; a usable default does not
acknowledge every enabled client.

The vectors contain section revisions, not a global counter. An unrelated field
in the same section can advance the desired revision while the consumer remains
`in_sync`, preserving its actual applied vector and timestamp. A failed attempt
retains that vector and exposes only a static `last_apply_error.code`. A rejected
typed request may leave `state: in_sync` with that error when desired and applied
inputs still match; successful repair clears the error.

Credential source `observed_inputs` requires a private comparison against the
whole retained credential document, including sibling Core proxy inputs. An
owned Provider transaction alone cannot prove a rotated proxy credential was
used. Unproved sources remain `unknown`, and a GET never upgrades them. Runtime
environment-key precedence is preserved; an uncovered missing reference remains
unavailable. Values, secret identifiers, private digests and runtime errors are
never exposed.

Receipts are process-local and rebuilt on restart. They add no persistence file,
watcher, restart operation or second configuration authority. Legacy/injected
states without a facade report `unknown`. Each consumer reports the fields it observes.
Tracking for `core.headless_auth` continues in
[#1876](https://github.com/bigduu/Bamboo-agent/issues/1876).

MCP receipts acknowledge successful transactional manager/client/tool-index
publication, including effective Core proxy inputs. They retain the exact MCP
section revision installed by that transaction, not a later facade snapshot.
A semantic no-op does not invent a new source version. Receipts are recorded
before fallible event-journal confirmation: a journal error cannot undo a real
runtime publication or leave its diagnostics on the old generation. This is a
publication receipt, not continuous connection health.

MCP credential bindings use the same whole-document proof as Provider. A
compound MCP credential transaction does not materialize sibling Core proxy
inputs, so a newly observed credential document alone cannot prove the running
proxy uses a rotated secret. Failed staging preserves the prior receipt; real
publication or restoration of already-applied inputs clears the matching error.
