# Messaging with Magpie

For a new Telegram or Feishu/Lark connection, use
[Magpie](https://github.com/bigduu/Magpie/tree/v0.2.0#install).
The [v0.2.0 release](https://github.com/bigduu/Magpie/releases/tag/v0.2.0)
uses Bamboo's public Chat API and requires Bamboo v2026.12.3 or later.
Choose the signed service plugin or the standalone binary. Run only one
receiver per bot.

## Migrate to Magpie

Bamboo's in-process `connect` bridge is deprecated. The first stable Bamboo
release containing this notice is the compatibility release. Existing
configurations continue to work throughout that release. There is no automatic
cutoff. [Removal](https://github.com/bigduu/Bamboo-agent/issues/901) requires a
later release and separate verification of the migration.

Check `GET /api/v1/bamboo/config/connect` on the intended Host. Its read-only
`deprecation` object reports whether the current section contains any platform
entries (`configured`) and whether it did at boot (`configured_at_startup`).
Either condition produces one `connect_deprecated` warning in the response.
The startup warning appears once per configured manager. Empty, incomplete or
invalid platform credentials can prevent delivery even when a platform is
listed. Check the section health and credential status separately. Correct
invalid settings before migrating.

### Prepare a private configuration

1. Back up the Bamboo data directory privately, including the credential store,
   its encryption material and `connect_sessions.json`. Keep the backup on a
   trusted device. Avoid printing settings, secrets or pairing responses in
   terminals, logs or tickets.
2. Pair a dedicated device with the target Bamboo Host. Use a trusted local or
   TLS connection. An existing paired device can request a one-time code with
   `POST /v2/pair/code`. Redeem it in `POST /v2/pair` with `code` and
   `label`. The owner can also pair with `root_password` and `label` when
   password access is enabled. Save the returned device token securely on
   first receipt. Never put the root password in Magpie.
3. Prepare a private file outside any watched service directory. Use a private
   directory and owner-only file access (0700 and 0600 on Unix). Magpie v0.2.0
   reads plaintext credentials. Use a secure editor and obtain the actual
   bot credentials from the platform or your secret manager. Bamboo credential
   references, encrypted values and masked settings cannot authenticate Magpie.

| Existing setting or source | Magpie v0.2.0 destination |
| --- | --- |
| Bamboo Host origin | `bamboo.base_url`, including scheme and port, without an API suffix or credentials |
| Pairing response | `device_id` → `bamboo.device_id`, `device_token` → `bamboo.token` |
| `connect.platforms[]` | Top-level `platforms[]`. Choose the intended active entry per platform. Keep `type` as `telegram` or `feishu` |
| Telegram `token`, `token_credential_ref`, `token_encrypted`, `token_configured` | Supply the bot token as `token`. Omit all Bamboo credential metadata |
| Feishu/Lark `app_id`, `app_secret`, `app_secret_credential_ref`, `app_secret_encrypted`, `app_secret_configured` | Copy `app_id` and supply the app secret as `app_secret`. Omit credential metadata |
| Feishu/Lark `domain` | Keep `feishu` (default), `lark` or the verified private HTTPS base. Check [long connection events and permissions](https://github.com/bigduu/Magpie/tree/v0.2.0#feishulark-setup) |
| `allow_from` | Preserve the exact string IDs for each bot, Telegram user IDs or Feishu open IDs. An empty list denies all inbound messages |
| `admin_from`, platform `id` | Omit both. Neither grants access in Magpie. Do not merge administrators into the allowlist |
| `project_id`, workspace defaults | Magpie v0.2.0 has no per-platform Project or workspace field. Check the target Host's default workspace and the Project of a disposable new chat. Keep the legacy bridge if required isolation cannot be reproduced |
| `connect_sessions.json` | Retain the original for rollback. Magpie manages its own `magpie_sessions.json` beside its config. Expect new chat bindings and keep existing Bamboo history intact |

### Verify and switch receivers

**Move one whole platform type at a time** or switch all platforms together.
Bamboo starts at most one bot of each type. Removing only the current bot can
activate a previously skipped bot after restart. Both bridges look up sessions
by platform, chat and sender. Their keys omit the bot identity and Host, so a
replacement bot could inherit the previous bot's history or Project. Inventory
every entry, including disabled or incomplete entries. Check the destination
for an existing `magpie_sessions.json` before starting Magpie. Use a fresh
private directory for a new bot or Host. Never copy an old map or reuse it
across bots or Hosts.

1. Check the [Magpie configuration shape](https://github.com/bigduu/Magpie/blob/v0.2.0/src/config.rs).
   Run `magpie --config /private/path/magpie.json --check` with the standalone
   binary against the target Host. This checks device access to
   `GET /api/v1/execute/defaults`. It does not test platform delivery.
2. Schedule a quiet interval. For a complete cutover, read the latest Connect
   section revision and use `PUT /api/v1/bamboo/config/connect` with
   `expected_revision` set to that value and `data` set to `{"platforms":[]}`.
   This replaces **all** entries. For a partial cutover, remove every entry of
   the migrating type. Keep only intended active bots of other types with their
   original IDs and credentials. Stop on a revision conflict and recheck the
   current settings. Restart Bamboo and verify which bots are running. Confirm
   the migrated type has no legacy receiver before activating Magpie. After a
   full cutover both configuration flags should be false.
3. Run the standalone binary with the private config, or install the signed
   plugin and place its private file at
   `<Bamboo data dir>/plugin_service_config/magpie/config.json`. Test each
   migrated bot with an allowed sender and an unlisted sender. Confirm a single
   reply, the expected Project and workspace, and the question and approval
   flow. Telegram polling conflicts or duplicate Feishu messages can indicate
   a second receiver.
4. If verification fails, stop Magpie before restoring the original active
   bots and credentials through Bamboo settings. Confirm each bot matches the
   original Host and session map. Restart Bamboo and verify delivery.
   Revoke unused device credentials and rotate compromised bot secrets. Keep
   encrypted backup generations protected. Never delete the shared credential
   store to remove a single connector.
