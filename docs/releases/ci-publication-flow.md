# CI and publication flow

- [Feature workflow](../../.github/workflows/ci.yml), [feature test catalog](../../scripts/run-feature-tests.cjs), and [routing tests](../../scripts/ci-routing.test.cjs)
- [Native diagnostics](../../scripts/native-test-owner.cjs) and [CI policy tests](../../scripts/ci-policy.test.cjs)
- [Archived workflow audit](https://github.com/bigduu/Bamboo-agent/blob/cf923ce5642a88e54caf10dbdae4132371e0f734/docs/ci-workflow-audit.md)

## Feature: test before dev

```sh
gh workflow run ci.yml -R bigduu/Bamboo-agent --ref dev \
  -f "snapshot_sha=$dev_sha" -f native_diagnostics=true
```

Feature CI checks the embedded frontend package, build scripts and server
resources. Lotus browser E2E runs in the frontend repository.

The Linux and Windows ARM64 embedded frontend jobs upload their Cargo output and
bounded Host failure diagnostics on failure. The `arm64-embedded-frontend` artifact
name includes the target, workflow run and attempt.

CI routes Jiandu identity, strict Clippy and release Cargo isolation to
Test. E2E Tests includes both Observer API-only runtime selections on the
tested merge snapshot, with the shared serde case executed once.

Native CI diagnostics include the Windows Ticket and read-only Project cases.
Set the optional Windows Ticket probe input for a single diagnostic probe,
or select the Linux Native Work budget input for its API-only checks.

The canonical feature driver runs the nine retained Planner artifact and
recovery cases serially from its compiled default engine test binary.
Test runs the two original API-only Clippy configurations for relevant changes.

### Feature runner allocation

Validation Source looks at the 20 most recent PR runs. It counts distinct dev
PRs with queued or running CI created in the last two minutes. The current
PR counts once. The limit stays fixed during the run. All 19
feature shards still run and report to the same required checks.

| Recent dev PRs | Concurrent feature shards per PR |
| --- | --- |
| 1 | 19 |
| 2 | 14 |
| 3 or 4 | 12 |
| 5 or more | 9 |

Manual runs and failed lookups keep all 19 slots available. The matrix
lists the longest shards first based on median execution time across
[five concurrent PRs](https://github.com/bigduu/Bamboo-agent/pull/5099).
GitHub assigns runners as they become available. Only the three Bash
summaries use the single CPU runner.

To evaluate a new order, measure from the end of Validation Source to
each shard start. The queue time reported for a job can exclude the wait
before the matrix creates it. Also compare the last CI completion across
the same number of concurrent PRs.

## Check a dev cut before release

Use the [dev queue](../../CONTRIBUTING.md#coordinate-dev-updates) to land an
independently reviewed feature. Every push to dev starts the read-only
[Dev source workflow](../../.github/workflows/dev-source.yml). Its job summary
records the merge, original CI run and attempt, PR, head, ordered parents and
tested tree. A missing or failed check requires investigation. It creates no
release ref, reserves no version and publishes nothing.

For an automatic integration, the release source is the tested integration
merge. The queue pins each member's authorized request, head and CI attempt
in the integration commit. Both commands below report the member PRs, heads,
CI runs and attempts alongside the proof for the combined tree. Use the
verified dev merge as the release cut.

A Markdown-only PR can pass the queue after the controller checks the full
file list, Quick Checks, both required summaries and the expected skip of
the feature summary. The push summary marks this as documentation only.
`check` and `latest` still require a successful feature summary for release.
After a documentation merge, expect `latest` to point to an earlier commit.
Check the excluded paths before publishing.

```sh
node scripts/dev-source.cjs check "$CUT_SHA"
node scripts/dev-source.cjs latest
```

The first command verifies one commit against protected dev history.
The second walks at most 25 first-parent commits from the current dev tip,
rechecking the original evidence and the workflow contract at each eligible
merge. Completion order of the background checks cannot move the selection
backwards. Warnings identify skipped commits. If `behindBy` is positive,
review the excluded changes before selecting that older source. If no
source verifies, the command fails. Investigate inaccessible logs or an
ambiguous run instead of guessing a SHA.

Use `source`, `number` and `runId` as the cut SHA, feature PR and accepted CI
run below. A verified source still requires publisher authorization, release
version ordering and all normal build, signature and registry checks.

## Release: build the final artifacts

Create `release/<SHA>` at the accepted `dev` commit and keep that source fixed.
The release workflow reserves an unused version, stamps it into a disposable
publishing checkout, and builds each required platform binary once. Package the
locked frontend and managed crates, then publish the original assets with the
same version and tag. Do not run Unit/E2E or rebuild the frontend here.

The workspace's standard `cargo build --release` uses `opt-level = "s"` to
optimize executable size and `lto = "off"`. The native release builder uses this
profile on every target and rejects compiler and profile overrides.

Once the new workflow is installed, dispatch it from protected `dev` with the
frozen source and the feature PR and CI run that accepted that source:

```bash
gh workflow run publish-crate.yml -R bigduu/Bamboo-agent --ref dev \
  -f "expected_source_sha=$CUT_SHA" -f "feature_pr=$FEATURE_PR" \
  -f "accepted_ci_run=$FEATURE_CI_RUN"
```

The controller checks `release/<cut-sha>` and builds that source, even if `dev`
has advanced. It does not build or test the controller revision. The allocator
chooses the release version; use the resulting tag and original artifacts for
promotion.

The frozen publisher fills the GitHub Release body with change subjects and
linked commit SHAs. It compares the accepted source with the previous published
stable ancestor and links the full Git history. The existing signed provenance
block continues to supply the machine-readable receipt.

GitHub Latest advances past a partially uploaded successor when its release
is still a draft with an incomplete signed receipt. The publisher verifies
the tag, source ancestry, version, crate name and archive checksum before
skipping each such upload. It checks the next highest registry version for
that crate so a missing release record cannot conceal a rollback. Cargo
publication checks always include the highest registry version, even for
drafts.

Use the existing release allocator, credentials and recovery mechanisms. Keep
publishing credentials out of test and build children that do not need them.
The frozen-source guard retries temporary GitHub metadata read failures using
fresh GET requests. Each read permits three retries after 1, 2, and 4 seconds.
Access errors and failed source checks still stop publication, and writes
remain outside the retry.
If infrastructure fails, retain successful outputs and retry only the missing
work with the same source/version. If a crate build may have started but its
original archive and signed checksum cannot be confirmed, stop for recovery;
do not rebuild it. A product fix goes through a feature branch and a new `dev`
acceptance before a new release cut.

### Resume an interrupted crate upload

For a frozen publisher with a signed `uploadInterruption` checkpoint, rerun
the failed jobs of the **original Publish Crate run**. Keep the source, tag,
release ID, publisher and version fixed. The controller checks the prior
attempts and the exact ordered checksum prefix. It verifies existing registry
archives, uses the retained original for a missing interrupted upload and
packages only the unstarted suffix. A dropped response never triggers an
immediate second PUT.

If the controller cannot establish the checkpoint or retained bytes, stop
and use reviewed recovery. A failed compile or interrupted retention without
a signed checkpoint does not authorize a new build. Older publishers keep
their original recovery rules.

### Completed fixed crate recoveries

These one-use recovery controllers completed before their versions were
published. The original runs identify the controllers and their source.

| Published release | Original recovery run |
| --- | --- |
| [v2026.10.11](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.10.11) | [Run 38423607573](https://github.com/bigduu/Bamboo-agent/actions/runs/38423607573) |
| [v2026.10.19](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.10.19) | [Run 40630148268](https://github.com/bigduu/Bamboo-agent/actions/runs/40630148268) |
| [v2026.11.22](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.11.22) | [Run 43716612383](https://github.com/bigduu/Bamboo-agent/actions/runs/43716612383) |
| [v2026.11.31](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.11.31) | [Run 44445170215](https://github.com/bigduu/Bamboo-agent/actions/runs/44445170215) |
| [v2026.11.43](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.11.43) | [Run 45466432507](https://github.com/bigduu/Bamboo-agent/actions/runs/45466432507) |
| [v2026.11.47](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.11.47) | [Run 45620056529](https://github.com/bigduu/Bamboo-agent/actions/runs/45620056529) |
| [v2026.11.48](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.11.48) | [Run 45735010234](https://github.com/bigduu/Bamboo-agent/actions/runs/45735010234) |
| [v2026.11.58](https://github.com/bigduu/Bamboo-agent/releases/tag/v2026.11.58) | [Run 46374314500](https://github.com/bigduu/Bamboo-agent/actions/runs/46374314500) |

The [archived recovery guide](https://github.com/bigduu/Bamboo-agent/blob/ad34df949489693df124b4c54286fee931c4839c/docs/releases/ci-publication-flow.md#fixed-v20261019-crate-recovery) retains the original version-specific inputs and receipt requirements.

## Main and consumers

### Compressed GitHub downloads

After protected Dev's original `Publish Crate` succeeds, the compressed-download
workflow checks the frozen source for `scripts/executable-downloads.py` and
authenticates the published v3 manifest. It writes one gzip file per native
executable with the suffix `.gz`, including `.exe.gz` on Windows. Up to three
workers within the pack job download, compress and verify targets concurrently.
The job checks that each archive expands to the approved original size and
SHA-256. After all five pass, it writes `bamboo-executable-downloads-v1.json`
in canonical target order and retains it with the archives. The manifest
binds their sizes and hashes to the original Bamboo manifest, version and source.

The protected publisher reuses the retained files and uploads the manifest
after GitHub reports all five archive identities. Retry its failed jobs in
the same compressed-download run. The original executable manifest and its
five raw assets remain the identities consumed by npm, Docker and existing
Bodhi releases. Historical frozen sources without the producer skip the
companion workflow.

### Desktop browser runtime

The desktop runtime consumer listens for the successful original `Publish Crate` workflow on protected Dev. A frozen v3 source with `browser-runtime/desktop.lock.json` opts into native desktop runtime packaging. The consumer authenticates the original executable manifest, packs the runtime for each of the five targets, and retains each archive before publication. The protected `bamboo-release` job verifies the original build outputs and uploads `bamboo-desktop-browser-runtimes-v1.json` after all five archives have been verified at the exact Bamboo release tag. The manifest binds the source and executable manifest SHA-256.

When the frozen lock sets `publishDetachedReceipts`, the updated publisher also exposes each archive's exact `receipt.json` bytes as `bamboo-browser-runtime-v1-<target>.receipt.json` before the companion manifest. The existing manifest digest authenticates these bytes. Desktop clients can compare the receipt's runtime file inventory with a local installation before downloading the archive. A companion manifest already published by an older controller can be verified with its original five archives.

Recover a publication failure by retrying the failed jobs of the same browser runtime workflow. Archives already verified by a successful pack step must be recovered from the original transport. This workflow uses the published executable release as its input and leaves its original asset digests and receipts intact.

The frozen source selects the native executable contract. The five-target v3
contract requires Linux ARM64 and Windows ARM64 feature evidence through the
existing feature aggregate and requires both binaries in the completed Release.
Verify each architecture and the original output identity. The v2 contract
keeps its existing three targets. See [shared executable assets](shared-executable-assets.md)
for the complete target and recovery rules.

Promote the release only after its required artifacts are published and checked.
Main stores the stable source and version/tag references without another product
build, Unit/E2E run or publication. Documentation and Docker consumers use the
original release or feature artifacts where applicable; they must not rebuild a
successful output simply to consume it.

### Documentation on GitHub Pages

The feature Documentation job runs Rustdoc once with all features and private
items. It writes the [Pages archive layout](https://github.com/actions/upload-pages-artifact/blob/main/action.yml)
with a `./` root, explicit parent directories before their children and paths
such as `./index.html`. The receipt uses site-relative paths such as `index.html`.
The job checks the layout and file digests before upload. It retains the
original TAR and a receipt with the tested merge, tree, workflow, Cargo
inputs and file digests for 90 days. An earlier successful Documentation
attempt can supply the site after a partial CI retry.

On a protected Main push, the Pages job checks the actual promotion and frozen
tag. It uses the published `release-provenance.json` to identify the accepted
CI run, attempt and tested merge. It follows that run's Documentation job to
its original upload and verifies the ZIP digest, source receipt and TAR
contents. It transfers the unchanged TAR
under a name unique to this deployment attempt. It repeats the source checks
and checks the live Main tip immediately before deploying. A stale push,
missing logs, expired upload or legacy loose-file site stops deployment.
Keep the existing site in place. A transient error can be retried on the same
current Main push. If Pages repeatedly fails at `syncing_files`, inspect
the original TAR with `tar -tf artifact.tar` and check the redirect with
`tar -xOf artifact.tar ./index.html`. A malformed archive or missing original
evidence requires a new accepted feature and normal release. Never rebuild
or repack documentation on Main.

Run `node --test --test-name-pattern='retained accepted feature site' scripts/ci-routing.test.cjs`
to exercise the workflow contract and local archive and promotion cases.

### Docker release consumption

Docker uses the executable contract recorded in the frozen source. For v3 it
binds the downloaded manifest hash to the original successful verification step
of the exact protected Dev Publish Crate run and attempt. Both Linux images
package their exact original release executables in the Bookworm runtime. The
consumer verifies both binary hashes, runs their version and loader checks,
and starts each image to check health
and the embedded frontend before accepting its platform digest. The versioned
index binds the verified digest for each architecture and the scan uses the
verified index digest. Retried image jobs verify and reuse the original candidate
by digest, including any digest already retained by that run. Historical v2 releases
supply the original Linux x64 executable and keep their frozen ARM64 image
build path. Run `node --test scripts/docker-publish.test.cjs` for the focused
release-selection and Docker packaging contracts.

## npm CLI package

The launcher includes `release-notes-v1.json` with its package name, version,
source revision and up to 64 recent non-merge subjects since the preceding
reachable version tag. Assembly reads local Git history at the authenticated
source. Clients can display the notes directly from the verified tarball.

[Publish Bamboo CLI to npm](../../.github/workflows/publish-npm.yml) runs on
protected Dev. After publishing the verified desktop manifest, the consumer
requests npm publication for the current stable release with the frozen source
and original Publish Crate run and attempt. The queued publisher checks again
that the version still advances npm. Set `BAMBOO_PAUSE_NPM_HANDOFF=true` to
suspend requests. A duplicate request leaves the original npm run in charge.
For manual recovery use the same version, source, publisher run and attempt.
The preparation job downloads the five original executables and verifies their
size and SHA-256 against the publisher's authenticated manifest. It packs one
archive per `@bigduu/bamboo-agent-<platform>-<arch>` package. The launcher
contains the manifest and the verified Browser Host and declares exact-version
optional dependencies for all five targets. npm selects the installed target
using the package's `os`, `cpu`, and Linux `libc` fields. The launcher verifies
and starts that local executable for CLI commands and `bamboo serve`.

The preparation job also requires the completed Release's desktop browser
manifest. It verifies the original browser archive and its receipt for each
target and packs them in `@bigduu/bamboo-browser-runtime-<platform>-<arch>`.
The launcher includes `bamboo-npm-assets-v1.json` with the npm archive sizes,
SHA-256 values and exact browser receipts. Its version, source and executable
manifest digest identify the verified Bamboo Release. Desktop consumers verify
the unpacked original assets against their approved release identities.

The `verify` operation packs and verifies all eleven archives without publishing.
The `stage` and `publish` operations retain the same archives and a receipt
with their SHA-256 and npm integrity. The upload jobs recheck those archive
hashes. Direct OIDC publication restores the archive set once and processes
the ten platform packages with at most four simultaneous uploads. An upload
slot is released as soon as npm returns; registry propagation is not part of
the upload slot. A separate readback phase polls all ten exact versions in
parallel. The launcher publishes only after every version and integrity passes.
Separate releases queue to serialize updates to `latest`.

For an absent platform version the upload phase attempts one upload. The
readback phase then checks the registry every 15 seconds for up to 30
minutes, including when the upload result is uncertain. The launcher runs
the same bounded check inline after its own publish. An existing version
must match the prepared integrity. A failed platform check fails the job
and blocks the launcher.

If the wait expires, inspect the exact public version before retrying. A
matching public version completes verification and needs no further upload.
For any necessary retry, use only the failed job with the retained archive.
For stage errors, inspect the npm staging area before retrying.

### Authorize the first platform package versions

1. In [npm Access Tokens](https://www.npmjs.com/settings/~/tokens), sign in as
   an account with publish access to `@bigduu`. Generate a granular access
   token limited to that package scope with **Read and write (stage only)**.
   [npm token instructions](https://docs.npmjs.com/creating-and-viewing-access-tokens/)
2. Add the token as the `BAMBOO_NPM_STAGE_TOKEN` secret in Bamboo-agent's
   [`bamboo-release` environment](https://github.com/bigduu/Bamboo-agent/settings/environments).
3. Run the workflow with `operation=stage` for a completed v3 release with an
   unused npm launcher version. Review and approve the ten platform packages at
   that exact version in npm's **Staged Packages** tab. The publisher waits for
   each approved archive before publishing the launcher from the same retained
   set. If approval takes longer, retry the failed publication job in that run.
   [npm staged publishing](https://docs.npmjs.com/staged-publishing/)

~~~bash
gh workflow run publish-npm.yml -R bigduu/Bamboo-agent --ref dev \
  -f operation=stage -f "version=$RELEASE_VERSION" -f "source=$CUT_SHA" \
  -f "publisher_run_id=$PUBLISHER_RUN_ID" -f "publisher_attempt=$PUBLISHER_ATTEMPT"
~~~

### Authorize subsequent npm versions

On npmjs.com, open **Settings** → **Trusted Publishing** for the launcher and
each platform package and choose **GitHub Actions**. Enter owner `bigduu`,
repository `Bamboo-agent`, workflow filename `publish-npm.yml`, and environment
`bamboo-release`. Enable **Allow npm publish**. The automatic handoff uses
`operation=publish` for subsequent completed v3 releases. npm supplies the workflow with
short-lived OIDC credentials and a provenance attestation.
[npm Trusted Publishing](https://docs.npmjs.com/trusted-publishers/)

## Rollout and historical releases

Land the feature and release workflow changes through the normal reviewed PR
flow. GitHub selects a `workflow_run` listener from the default branch. At the
time of this guide, the default is protected `dev`, so merging the listener into
`dev` enables automatic Docker consumption even before Main is promoted. After
the first publisher succeeds, check its corresponding Docker run before doing
anything else. Do not manually dispatch a duplicate consumer. If a consumer run
failed, recover its failed jobs in the same run and reuse its verified outputs
when the installed controller can safely do so.

Automatic `workflow_run` events use read-only GitHub Actions cache access: they
restore cached layers but do not export them. A protected Dev manual dispatch may
export an optional cache; an export failure does not bypass image verification.
If an older automatic controller failed because it attempted a cache export,
wait for all its jobs to finish, preserve the failure and inspect each target's
candidate and final image. After the reviewed controller fix reaches Dev, an
exact-version/source manual recovery may reuse verified candidates and build
only a failed target whose candidate is confirmed absent. Unknown registry state
or a missing candidate for an already completed image stops recovery.

If the expected automatic run is confirmed missing, or the failed-controller
recovery above applies, recheck the live default branch and installed listener.
For v3, provide the successful Publish Crate run and exact attempt whose
verification step completed for that version and source. The original Actions
check and step log must still be available.

```bash
gh workflow run docker-publish.yml -R bigduu/Bamboo-agent --ref dev \
  -f "version=$RELEASE_VERSION" -f "source=$CUT_SHA" \
  -f "publisher_run_id=$PUBLISHER_RUN_ID" -f "publisher_attempt=$PUBLISHER_ATTEMPT"
```

For historical v2, provide only the exact version and source:

```bash
gh workflow run docker-publish.yml -R bigduu/Bamboo-agent --ref dev \
  -f "version=$RELEASE_VERSION" -f "source=$CUT_SHA"
```

Recheck the live default branch, installed listener and actual runs before
recovery; a staged branch alone does not activate a listener.

Keep old release tags, source identities, signed receipts and recovery inputs.
Their original instructions remain in the [historical guide](https://github.com/bigduu/Bamboo-agent/blob/ce89b4fcf4a45014cccb3bc7f817613ddcfa7eb2/docs/releases/ci-publication-flow.md).

Run `node --test scripts/release-source.test.cjs` for the eight retained historical
dispatch/preflight regressions. Their `workflow_run` checks read the hash-checked
publisher fixture from `f0eb67c378e87e203fe490c85c54a89683608624`, rather than the
active `publish-crate.yml`; the original v2/v4 producer and rejection cases stay.
This file is not directly selected by feature CI. Current frozen-Dev positive and
negative admission coverage remains in `crate-release.test.cjs` and
`ci-routing.test.cjs`, both selected by `Quick Checks`. Historical compatibility
does not authorize publication through the current frozen-Dev entrypoint.

### Crate-stage observations

The existing crate publisher emits JSON lines with types
`bamboo.crate_release.timing.v1` and `bamboo.crate_release.summary.v1`.
Records identify only the release version, public crate and fixed phase names;
they do not include command output, credentials, receipts, asset URLs or errors.
`elapsed_ms` includes child phases; `self_ms` excludes them. Summaries add only
self time, so nested preparation, upload and verification are not counted twice.
Each crate and the whole publication report `phases_ms` and `dominant_phase`.

The frozen publisher separates verification compilation, retained-original
lookup/read/write/readback, receipt persistence, upload attempts, rate-limit
waits, index visibility and downloaded-archive verification. An already-visible
crate skips preparation/upload timings, not checksum and source verification.
The historical Cargo path reports its combined compile/upload command as
`cargo_publish`; it does not claim a second isolated verification compile.
Timings use a monotonic clock and do not control retry waits or publication.
A failed operation retains its original failure and emits a failed summary;
unavailable clocks produce unknown durations rather than a made-up measurement.

Collect these records from the next ordinarily authorized release, with its
source/run/attempt and cache state. Adding instrumentation alone does not measure
a speedup or establish which phase dominates a real release.

### Recorded baseline

For `v2026.10.15`, source
`d4e79947805957418b0ed18d4b05ac7bcbb1dc2d`, the October 21, 2026 run spent about
75 minutes in [post-merge main CI](https://github.com/bigduu/Bamboo-agent/actions/runs/39602293449).
The [publisher](https://github.com/bigduu/Bamboo-agent/actions/runs/39613148725)
then spent about 22 minutes on the crate stage, followed by native builds whose
slowest job took about 42 minutes, and about 2 minutes on final asset publication.
From the main merge to complete assets, elapsed time was about 2 hours 24 minutes,
excluding pre-merge acceptance.

That historical source required all four v1 targets; its longest native job was
macOS Intel. The v2 contract has three targets and v3 has five. Compare each source contract
separately and retain exact source/run/attempt/platform details when measuring
the new workflow. These timings explain the optimization; they do not claim a
measured speedup for an unpublished candidate.

Parallel execution changes the post-preparation critical path from approximately
`crate duration + slowest native duration` to their maximum, plus preparation,
runner waiting and finalization. Measure the real run; this is the scheduling
model, not a promised duration or percentage improvement.

## Publishing official Bamboo plugins

Nova and Jiandu publish signed bundles and npm packages independently from
their own repositories. The Bamboo workflow `publish-plugins.yml` is for
historical Nova 0.3.1 and Jiandu 0.8.0 receipts only.

Publish each stable release under its own package name and npm `latest` tag.
The producer signs the exact UTF-8 bytes of a `bamboo-plugin-release/v1`
statement with its existing Ed25519 key. Put those bytes in
`package.json.bambooRelease.payload` as a string and the hex signature in
`bambooRelease.signature`. Bind the plugin ID, version, bundle SHA-256,
manifest SHA-256 and raw executable SHA-256 for every supported platform.
Nova also signs the digest of its separate macOS application archive.

Verify the public tag, statement, tarball integrity and installation from
the registry. Bamboo discovers each plugin independently and retains the
signed statement for offline verification. Compatible releases require no
Bamboo, Lotus or Bodhi version changes. A new signing key or incompatible
host protocol still requires a separate compatibility review.

Keep the pre-protocol receipts in `official-nova.json`, `official-jiandu.json`
and the legacy npm archive table frozen. They allow migration from existing
installs and verification of Nova 0.3.3 and Jiandu 0.10.0. Never add new
versions to those tables. If a release has missing or incorrect signed
metadata, publish corrected bytes with a fresh version.
