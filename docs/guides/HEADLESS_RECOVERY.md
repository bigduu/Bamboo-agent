# Recover new output files after a headless interruption

Use this optional feature on a private worker when losing a scratch directory or container would also lose a useful draft. Bamboo retains **unverified** file revisions in a separate directory chosen by the operator. It never promotes a draft, restores over a file, resumes a command, or grants a tool permission.

## Enable recovery

Create a private, persistent directory for the recovery journal. Bind it to durable storage before starting a disposable container. Choose one to sixteen existing output roots dedicated to the job. Use absolute paths without symlinks or parent traversal. Keep the journal outside every output root, Bamboo's data directory, and all log and artifact exports.

For example, assume the worker has private directories at `/work/output`, `/work/scratch` and `/private/recovery`. Start the CLI with an ordinary prompt.

```sh
bamboo -p "Build a draft in /work/scratch and deliver the checked version in /work/output" \
  --recovery-dir /private/recovery \
  --recovery-root /work/output \
  --recovery-root /work/scratch
```

The same arguments follow the ACP subcommand.

```sh
bamboo acp --recovery-dir /private/recovery \
  --recovery-root /work/output --recovery-root /work/scratch
```

Only authorize roots where other users and jobs cannot create or replace files. Never designate a shared temporary directory or a home directory. Keep secrets out of these roots. The journal contains local paths and file contents. Restrict local access and review or discard it before sharing any artifacts. Isolate the worker if commands should have no access to journal contents. File permissions alone cannot isolate processes running as the same user.

## Inspect a draft

Each invocation gets a random directory under the recovery directory. A revision is written and synced before Bamboo updates `manifest.json`. Read the manifest on the trusted host after stopping the worker.

```sh
jq '{session, status, verified, skipped, revisions}' /private/recovery/*/manifest.json
```

- A provider error, cancellation, timeout, or pause retains the journal. A hard kill may leave a `running` manifest with the last published revisions. Normal completion removes the invocation's journal and copies.
- Each revision records the original `source`, a directory-local opaque `file` name, its `bytes`, `sha256` and `origin`. Entries follow recording order. Compare the digest of a selected copy, inspect its contents in isolation, and verify it against the intended requirements. Interrupted commands may leave partial files. Never execute recovery files or use paths from a manifest without independently validating them.
- A positive `skipped` count indicates skipped capture attempts. Unrecognized commands and deliberately excluded paths may have no entry at all. If a checkpoint fails, Bamboo stops admitting new copies and reports `storage_failed` if it can update the manifest. The host waits up to two seconds for final publication. Slow filesystems can still delay worker shutdown, so prefer local storage and review warnings before removing a worker. Remove the private copies once you have finished with them.

## Coverage and limits

Bamboo observes newly created files from structured writes and literal output redirects in ordinary `exec_command` shells. It also retains later revisions seen via these mechanisms, including edits to an already recorded file. Shell observation checks specific destinations before spawn and again at command completion. It does not enumerate directory contents. A quoted filename or a literal redirect with a here-document is supported. Explicitly sandboxed Project shells are excluded.

Pre-existing files, symlinks, hard links, hidden relative components, empty files and common credential patterns are excluded. Credential detection is heuristic. The per-invocation limits are 64 revisions, 4 MiB per file and 16 MiB of total contents. Each shell command tracks up to 16 literal destinations. Shell expansions, paths hidden inside another program, nested directory changes, and intermediate versions created and deleted within a single command may not be captured. Abrupt termination before publication, concurrent writes and filesystem failures can prevent recovery. Keep the original inputs independently protected.
