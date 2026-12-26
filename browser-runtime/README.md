# Bamboo browser runtime

The server runs `host.cjs` in a Node process shared by chat browsers. Each chat owns its pages. Both backends use the pinned `playwright-core` package. Without a Bodhi native transport the Host uses Chromium headless shell. Lotus and Nova are not runtime dependencies.

## Isolated browser

The browser tool targets the chat workbench by default. To use a separate headless Chromium process, start with `{"action":"tabs","instance":"isolated"}`. Include `"instance":"isolated"` on every subsequent call. Omit `profile_mode` and session IDs. Navigate, read a snapshot and pass the latest isolated `page_epoch` as `expected_epoch` for interactions. The same permission checks apply. Workbench epochs are invalid here.

Use `close_isolated` with the same instance and its latest epoch to end the process. The Host also closes it on chat deletion, account reset, shutdown or the first idle sweep after 15 minutes. Only one isolated process per account can run at once. A busy caller can retry after release. The next process starts with an empty temporary profile.

The macOS headless Host uses its own quota volume under `browser-isolated-v1`. Its temporary files are removed on confirmed close and the fixed volume can be reused. Linux and Windows use the existing temporary clean provider without an APFS quota. Native desktop and CEF-only hosts reject isolated calls without opening workbench views.

## Streamed workbench viewports

An active headless tab reports `device_scale_factor` alongside its CSS `viewport`. Clients can send a scale from 1 to 2 with a width of 320–2048 and a height of 240–2048 CSS pixels. An omitted scale selects 1×. Changing either size or scale advances the page epoch. Older hosts without this field accept the original 1200 × 1000 maximum.

The headless compositor supports 2× output. Each tab requests its own JPEG dimensions. Input, frame headers and agent screenshots stay in CSS pixels. For unusually dense images the host reduces JPEG quality and can fall back to CSS resolution to stay within the 2 MiB transport limit.

## Experimental CEF-only views on macOS

Bodhi can opt into native pages after probing `bamboo --managed-browser-cef-protocol` for version 1. It supplies `BODHI_CEF_SOCKET` and `BODHI_CEF_TOKEN` to the sidecar. Bamboo removes the pair from its general environment and passes them only to a compatible v2 Host. The Host authenticates one private Unix socket and requires the bridge to advertise `contexts: true` before creating any views. Each shared or clean tab has one CEF view with Playwright attached to that view. A failed attachment fails the action. No TCP debugger or fallback shell is opened.

Bodhi owns the CEF profile, cookies and extensions. Shared chats specify the `shared` context. Each clean chat receives a random context key, reuses it across tabs and releases it on close. Reopening the same chat creates a fresh key. The Host skips its old shared account checkpoint in this mode. The production Host supplies the admitted profile directory’s device and inode during the authenticated handshake. Bodhi checks the mounted directory before opening the CEF profile inside the existing 384 MiB storage quota.

The desktop workbench places the view using the active state's opaque `native_view_id`. Native window geometry determines CSS coordinates. A remote frame request enables JPEG capture of the same page for 30 seconds, renewed by further requests. Tool screenshots remain available independently.

A user-gesture HTTP(S) popup opens a separate managed tab in the opener’s chat. The Host validates the target and chat, enforces capacity and performs a fresh navigation. This mode does not preserve a script reference to the opener, form POST data, or an about:blank handoff.

Agent downloads use the existing selector, source page, redirect and 256 KiB checks. A hidden transient CEF tab streams the verified response via its private DevTools session and closes after the attempt. The Host also supports the synchronous Blob capture path. Manual downloads from the visible tab require native approval in Bodhi.

Run `node --test cef-bridge.fixture.cjs` from this directory to exercise the Host against disposable Chromium targets. To test an isolated Bodhi development instance, run `node only-smoke.cjs` with its private test socket and token in the environment. This driver blocks Host child launches, points Playwright at a missing browser and checks synthetic HttpOnly cookies, localStorage, multiple tabs, actions, captures, managed popups, bounded downloads and scope retirement. Both tests use synthetic storage admission and run independently of production APFS checks.

## macOS storage checks before the first page

If opening a browser returns HTTP 503, check the reason in the response.

- `browser_storage_backing_inspection_timeout` means the macOS disk image check ran out of time. Let pending disk operations finish. An interrupted first setup will stay blocked even after the operation ends.
- `browser_storage_backing_attached_without_mount` means macOS still reports an attachment without a mounted volume. Quit Bamboo after active work finishes and check Disk Utility for pending image operations. Do not force a detach.
- `browser_storage_preparation_incomplete` means an earlier setup stopped before the image was ready. Bamboo deliberately blocks automatic retries. Keep the image and preparation records intact. Report the reason and macOS version for recovery assistance without sharing the profile or its path.

## macOS recovery after an unconfirmed browser exit

If opening a browser returns HTTP 503 with `browser writer exit unconfirmed`, Bamboo cannot confirm that the previous browser has stopped writing to the account. A subsequent HTTP 404 with `browser_not_open` means this chat has no open browser.

After active tasks finish, quit and reopen the desktop app to restart Bamboo. If the account remains locked, explicitly choose **Open as a clean session**. The clean session starts without the account’s sign-in state. The first recovery allocates a separate 512 MiB APFS image under `browser-clean-recovery-v1` and requires at least 1.5 GiB of available disk space. Later clean sessions reuse the bounded volume with fresh browser contexts.

Shared sessions remain blocked until Bamboo can verify the original close. Keep the original profile and its markers intact. A live owner, a failed lock, or an unconfirmed exit on the recovery volume cannot trigger another recovery volume.

For local development on macOS (Node 20 or newer):

```sh
cd browser-runtime
npm ci
./node_modules/.bin/playwright-core install --only-shell chromium
PLAYWRIGHT_BROWSERS_PATH="$HOME/Library/Caches/ms-playwright" npm run test:runtime
```

`BAMBOO_BROWSER_NODE`, `BAMBOO_BROWSER_HOST_SCRIPT`, and `BAMBOO_BROWSER_EXECUTABLE` may point to absolute bundled paths. Without those overrides, Bamboo uses `node` on `PATH`, this source `host.cjs`, and Playwright's installed browser cache. `PLAYWRIGHT_BROWSERS_PATH` can select a different development browser cache. Bodhi sets all three bundled paths for the desktop app.

## CI shards

The CI matrix installs the locked runtime for every shard and downloads Chromium for `host`, `profile`, and `shared`. The `other` shard runs its tests with an empty Playwright browser path. Assign new tests that launch Chromium to a browser-backed shard. CI runs each runtime test file once and requires every case to pass. [Browser runtime matrix](../.github/workflows/ci.yml)

## Desktop runtime package

From a checked-out source commit, run `node scripts/pack-browser-runtime.cjs <native-target> <existing-output-directory>` on the target's native runner. The command fetches Node and the browser using the exact `desktop.lock.json` digests, copies the Browser Host and its npm lock, and emits `bamboo-browser-runtime-v1-<native-target>.tar.gz` plus its identity on stdout. It records the source, target, and full runtime file digest in `receipt.json`. Windows ARM64 uses native Node and the pinned Windows x64 Chromium. Linux ARM64 uses the matching Playwright Chromium archive.

This command stages an original output for feature verification or later publication. The frozen release workflow owns transport and public asset registration.

## Verify isolation and APFS quota failures on macOS

Run these opt-in integration tests from the repository root with Node, Rust and at least 1.5 GiB of available space. It needs permission to create and mount up to two disposable 512 MiB disk images at a time. Unset any custom `BAMBOO_BROWSER_HOST_SCRIPT`, `BAMBOO_BROWSER_NODE` and `BAMBOO_BROWSER_EXECUTABLE` values first.

```sh
# The Host uses a private HOME on the volume. Keep the browser binaries outside it.
export PLAYWRIGHT_BROWSERS_PATH="$HOME/Library/Caches/ms-playwright"
npm ci --prefix browser-runtime
(cd browser-runtime && npx --no-install playwright-core install chromium)
export BAMBOO_TEST_JIANDU_PLUGIN="$(python3 scripts/install-jiandu-test-plugin.py)"
BAMBOO_FRONTEND_BUILD_MODE=api-only cargo test --locked -p bamboo-server --test browser_apfs -- --ignored --nocapture --test-threads=1
```

The isolation test opens both browsers on separate verified volumes. It checks login state, tabs, interaction, screenshots, downloads and the removal of temporary profiles after close and chat deletion.

The quota test opens a fresh account and a loopback site through the production Chromium Host. It verifies the image and the 384 MiB quota before filling a temporary file on the mounted volume. It reports the native capacity error separately from the IndexedDB transaction failure. After releasing its own filler, it checkpoints another session cookie, closes the writer and checks both cookies, localStorage and IndexedDB on restart. A synthetic writer fence on the closed account must block both reopening and reset. The final explicit reset must clear the site.

A successful run detaches the verified fixture without force and removes the temporary account. A failed run prints the fixture path and leaves it for inspection. Check for an active writer and an attached image before cleanup. Never remove a mounted tree or clear an uncertain writer fence.

## Browser network permissions

**Domain rules apply only to destinations the tool specifies directly.** If you
deny navigation to a site, a page you already opened can still contact that
site and send data there, even after an action finishes. Only open pages and
approve scripts you trust with the browser's signed-in state. If you require a
network block, enforce it outside the browser tool at a boundary that controls
the browser process's traffic.

### What an approval covers

| Operation | What Bamboo checks |
| --- | --- |
| `browser` with `navigate` | `HttpRequest` for the requested HTTP(S) URL. The origin matcher compares scheme, host and port. The rule applies to the initial destination. |
| `WebFetch` | `HttpRequest` for the host extracted from a valid URL. This resource differs from the URL used for browser navigation. |
| Click, type, select, submit through a control, change tabs, use history or handle a dialog | `BrowserInteraction` for the action and page epoch. The page determines the resulting traffic. |
| `browser_eval` | `BrowserInteraction` bound to the page epoch and a fingerprint of the exact URL and script. The URL identifies the page where the script runs. The script can read the page and send its data elsewhere. |
| List tabs, snapshot or screenshot | No additional permission from this classifier. Existing chat and page controls still apply. |

The [tool classifier](../crates/infra/bamboo-permission/src/tool_permissions.rs)
creates these resources before dispatch. [Permission matchers](../crates/infra/bamboo-permission/src/policy.rs)
operate on those resources. A rule denying a matching tool request still denies
that request. Allowing a page action never creates an HTTP grant for a later
tool call.

### What happens inside the browser

The [workbench handlers](../crates/app/bamboo-server/src/handlers/agent/browser.rs)
accept user actions separately from model tool dispatch. For example,
`navigate` checks the session and URL and forwards the expected epoch. The
[browser tool](../crates/app/bamboo-server/src/tools/browser.rs) and
[page script tool](../crates/app/bamboo-server/src/tools/browser_eval.rs)
use the invoking chat's identity. Page scripting targets the workbench only.

In the [Chromium host](host.cjs), `configureContext`
checks navigation requests it sees with `checkUrl`, which accepts HTTP(S)
without embedded credentials. The route continues other requests. It never
consults Bamboo's domain rules. The checks for chat ownership, stale pages,
popup adoption and download attribution serve separate purposes. A stale
result cannot retract a request already sent.

The same decision applies across the shared context, including background tabs.
A clean profile or isolated browser changes state sharing, without adding a
domain filter. Examples include subframes, images, fetch and XHR, forms,
WebSocket connections, popups and their first loads, redirect hops and delayed
callbacks. Browser security controls still apply. A page can send a request
even when the browser prevents it from reading the response.

### Approval and notification flow

1. The [executor](../crates/engine/bamboo-tools/src/executor.rs) evaluates
   the tool request. A denial stops dispatch. If approval is required, it goes
   to the configured proxy or interactive session. If execution cannot pause or
   no approval channel is available, the tool fails without dispatch.
2. Explain the direct-target limit when requesting navigation or page script
   approval. Keep the warning in the request handed to an approval proxy and [restored script approval](../crates/app/bamboo-server/src/handlers/agent/respond/handlers/pending.rs)
   while hiding the code, target URL and private resource. The explanation is
   display text. Grant identity, policy revision and decision scopes stay intact.
3. A destination discovered inside Chromium creates no new Bamboo approval,
   notification or pending decision. This also applies with no UI connected.
   The page may remain active after the tool returns or the user switches tabs.
   Do not rely on a script scan, a page hook or a temporary route to block traffic.

### Regression checks

- In `bamboo-permission`, verify navigation, click and script resources
  separately. Changing the page epoch, URL or code must invalidate script reuse.
- In `bamboo-tools` and `bamboo-server`, check both fresh and recovered script
  questions, delegated approval and redaction. The warning must survive even
  when the script and URL are hidden.
- In [shared-host.test.cjs](shared-host.test.cjs), use
  two loopback origins and release the first response only after the eval reply.
  The second request must reach the other origin without another tool call.
  This exercises real Chromium with synthetic storage admission. The classifier
  and browser tests cover different layers.

Decision recorded for [#1247](https://github.com/bigduu/Bamboo-agent/issues/1247)
and [#4949](https://github.com/bigduu/Bamboo-agent/issues/4949), preserving
[page scripting](https://github.com/bigduu/Bamboo-agent/issues/1219) and
[shared browser controls](https://github.com/bigduu/zenith/issues/285).
