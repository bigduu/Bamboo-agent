# Bamboo browser runtime

The server runs `host.cjs` in a Node process shared by chat browsers. Each chat owns its pages. The host uses the pinned `playwright-core` package and Chromium headless shell. Lotus and Nova are not runtime dependencies.

## macOS recovery after an unconfirmed browser exit

If opening a browser returns HTTP 503 with `browser writer exit unconfirmed`, Bamboo cannot confirm that the previous browser has stopped writing to the account. A subsequent HTTP 404 with `browser_not_open` means this chat has no open browser.

After active tasks finish, quit and reopen the desktop app to restart Bamboo. If the account remains locked, explicitly choose **Open as a clean session**. The clean session starts without the account’s sign-in state. The first recovery allocates a separate 512 MiB APFS image under `browser-clean-recovery-v1` and requires at least 1.5 GiB of available disk space. Later clean sessions reuse the bounded volume with fresh browser contexts.

Shared sessions remain blocked until Bamboo can verify the original close. Keep the original profile and its markers intact. A live owner, a failed lock, or an unconfirmed exit on the recovery volume cannot trigger another recovery volume.

For local development on macOS (Node 20 or newer):

```sh
cd browser-runtime
npm ci
./node_modules/.bin/playwright-core install --only-shell chromium
npm run test:runtime
```

`BAMBOO_BROWSER_NODE`, `BAMBOO_BROWSER_HOST_SCRIPT`, and `BAMBOO_BROWSER_EXECUTABLE` may point to absolute bundled paths. Without those overrides, Bamboo uses `node` on `PATH`, this source `host.cjs`, and Playwright's installed browser cache. `PLAYWRIGHT_BROWSERS_PATH` can select a different development browser cache. Bodhi sets all three bundled paths for the desktop app.

## CI shards

The CI matrix installs the locked runtime for every shard and downloads Chromium for `host`, `profile`, and `shared`. The `other` shard runs its tests with an empty Playwright browser path. Assign new tests that launch Chromium to a browser-backed shard. CI runs each runtime test file once and requires every case to pass. [Browser runtime matrix](../.github/workflows/ci.yml)

## Desktop runtime package

From a checked-out source commit, run `node scripts/pack-browser-runtime.cjs <native-target> <existing-output-directory>` on the target's native runner. The command fetches Node and the browser using the exact `desktop.lock.json` digests, copies the Browser Host and its npm lock, and emits `bamboo-browser-runtime-v1-<native-target>.tar.gz` plus its identity on stdout. It records the source, target, and full runtime file digest in `receipt.json`. Windows ARM64 uses native Node and the pinned Windows x64 Chromium. Linux ARM64 uses the matching Playwright Chromium archive.

This command stages an original output for feature verification or later publication. The frozen release workflow owns transport and public asset registration.
