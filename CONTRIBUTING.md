# Contributing to Bamboo

First off, thank you for considering contributing to Bamboo! It's people like you that make Bamboo such a great tool.

## Code of Conduct

This project and everyone participating in it is governed by the [Bamboo Code of Conduct](CODE_OF_CONDUCT.md). By participating, you are expected to uphold this code.

## How Can I Contribute?

### Reporting Bugs

Before creating bug reports, please check the issue list as you might find out that you don't need to create one. When you are creating a bug report, please include as many details as possible:

- **Use a clear and descriptive title**
- **Describe the exact steps to reproduce the problem**
- **Provide specific examples to demonstrate the steps**
- **Describe the behavior you observed and what behavior you expected**
- **Include logs and screenshots if helpful**
- **Specify your environment** (OS, Rust version, bamboo version)

### Suggesting Enhancements

Enhancement suggestions are tracked as GitHub issues. When creating an enhancement suggestion, include:

- **Use a clear and descriptive title**
- **Provide a detailed description of the suggested enhancement**
- **Explain why this enhancement would be useful**
- **List some examples of how it would be used**
- **Specify which module/component it affects**

### Pull Requests

- Fill in the required template
- Do not include issue numbers in the PR title
- Include screenshots and animated GIFs in your pull request whenever possible
- Follow the Rust code style guidelines
- Include tests for new functionality
- Update documentation for changed functionality
- End all files with a newline

## Development Setup

### Prerequisites

- Rust 1.97 or later
- Cargo
- Git

### Setting Up Your Development Environment

1. Fork and clone the repository:
   ```bash
   git clone https://github.com/YOUR_USERNAME/bamboo.git
   cd bamboo
   ```

2. Create a branch from the integration branch for your changes:
   ```bash
   git checkout dev
   git pull --ff-only
   git checkout -b feature/my-new-feature
   ```

3. Build the project:
   ```bash
   cargo build
   ```

4. Run tests:
   ```bash
   cargo test
   ```

5. Run the server:
   ```bash
   cargo run -- serve
   ```

### Running Tests

```bash
# Verify the complete workspace on the minimum supported Rust version
cargo +1.97.0 check --locked --workspace --all-targets --all-features

# Run all tests
cargo test

# Run specific test suite
cargo test --test server_integration

# Run tests with verbose output
cargo test -- --nocapture

# Run specific test
cargo test test_bamboo_config_default
```

Feature GitHub CI runs [one shared Unit/E2E executor](docs/testing/ci-test-blocks.md).
Native-platform and retained historical release jobs can be rerun independently.

Use `node scripts/test-full.cjs` to run the default suite with bounded parallelism.

For opt-in local groups, compile once per explicit input profile and retain
independent group evidence with the [grouped test controller](docs/testing/test-groups.md).
Its lightweight fixtures need only Node; it changes no CI or release gate.

### Code Style

We follow standard Rust conventions:

- Use `cargo fmt` to format your code
- Use `cargo clippy` to catch common mistakes
- Write documentation comments for public APIs
- Follow the [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/)

### Commit Messages

- Use the present tense ("Add feature" not "Added feature")
- Use the imperative mood ("Move cursor to..." not "Moves cursor to...")
- Limit the first line to 72 characters or less
- Reference issues and pull requests liberally after the first line
- Consider starting the commit message with an applicable emoji:
  - 🎨 `:art:` when improving the format/structure of the code
  - 🐎 `:racehorse:` when improving performance
  - 🚱 `:non-potable_water:` when plugging memory leaks
  - 📝 `:memo:` when writing docs
  - 🐛 `:bug:` when fixing a bug
  - 🔥 `:fire:` when removing code or files
  - 💚 `:green_heart:` when fixing the CI build
  - ✅ `:white_check_mark:` when adding tests
  - 🔒 `:lock:` when dealing with security
  - ⬆️ `:arrow_up:` when upgrading dependencies
  - ⬇️ `:arrow_down:` when downgrading dependencies

### Project Structure

Bamboo uses a Cargo workspace with the following crates under `crates/`:

```
bamboo/
├── src/                    # Main crate (bamboo-agent root)
│   └── bin/bamboo.rs       # CLI binary entry point
├── crates/
│   ├── bamboo-agent-core/  # Agent runtime core, composition, storage, tools
│   ├── bamboo-compression/ # Context compression and summarization
│   ├── bamboo-domain/      # Domain types: sessions, tools, workflows, schedules, MCP
│   ├── bamboo-engine/      # Agent engine: MCP, metrics, runtime, skills
│   ├── bamboo-infrastructure/ # Config, LLM providers, process management, storage
│   ├── bamboo-memory/      # Memory system: durable memory, budget, Dream notebook
│   ├── bamboo-server/      # HTTP server, handlers, routes, app state
│   └── bamboo-tools/       # Tool registry, executor, orchestrator, built-in tools
├── tests/                  # Integration tests
├── Cargo.toml              # Workspace manifest
└── README.md
```

### Workspace Crate Responsibilities

| Crate | Responsibility |
|---|---|
| `bamboo-agent-core` | Agent system composition, workspace state, core agent types |
| `bamboo-compression` | Context compression, summarization, token limits |
| `bamboo-domain` | Domain types for sessions, tools, workflows, schedules, MCP config |
| `bamboo-engine` | Agent engine: MCP integration, metrics, runtime, skill execution |
| `bamboo-infrastructure` | Configuration management, LLM providers, process management, SQLite storage |
| `bamboo-memory` | Memory system, token budget management, Dream notebook |
| `bamboo-server` | HTTP server, request handlers, routes, session app state |
| `bamboo-tools` | Tool registry, executor, orchestrator, built-in tools, permission system |

### Module Guidelines

- Each module should have a clear responsibility
- Use `mod.rs` to re-export public APIs
- Document all public items
- Include unit tests within modules
- Keep module dependencies minimal

### Testing Guidelines

- Write tests for all new functionality
- Before merging to dev, run affected tests locally in the assigned executor
- Add or update regression coverage for changed behavior, including relevant
  normal and failure cases; record source SHA/tree, commands, selection and results
- Missing or failing relevant local tests block merge; compilation is not test evidence
- Dev CI requires disjoint Unit/E2E runtime success and normal review; fix
  failures in the feature branch before merging into dev
- Use descriptive test names
- Include edge cases in tests
- Use `#[tokio::test]` for async tests
- Use `tempfile` for tests that need file system access
- On macOS, use `scripts/run-macos-server-lib-tests.sh` for the monolithic
  `bamboo-server` lib-test. The library package's directly linked test/example
  artifacts disable Apple's compact-unwind table because the crate's DWARF
  unwind records exceed that format's 16 MiB offset limit. DWARF unwinding and
  line tables remain enabled for panic backtraces and debugging. The flag has
  no final-link effect while creating the rlib and is not propagated to
  downstream dev/release binaries.

### Documentation Guidelines

- Update README.md if you change functionality
- Update API documentation with `///` comments
- Include examples in documentation
- Keep CHANGELOG.md updated
- Add inline comments for complex logic

## Release Process

Follow the same [delivery workflow](docs/delivery-workflow.md) and
[CI and publication guide](docs/releases/ci-publication-flow.md) as every agent.

### Feature and dev

Open a feature PR to `dev`. Run and fix its Unit and E2E tests before merging.
Keep each test selection with one CI owner and reuse compatible build output;
separate operating systems or feature configurations may need separate output.
Record the actual source and results, and resolve review findings before merging.

#### Coordinate dev updates

Use a trusted checkout of current `dev` and authenticate the GitHub CLI
with permission to dispatch Actions. Finish focused tests before opening
a PR. Get independent review and explicit permission to merge the exact
head, add `review:agent` and remove `review:needed`. A label alone gives
the queue no authority. Keep the branch stable after submission.

```sh
node scripts/dev-queue.cjs
node scripts/dev-queue.cjs --land PR_NUMBER HEAD_SHA
```

The first command shows the queue. Run the second once with the full SHA.
It returns the [request](.github/workflows/dev-request.yml) run. A successful
run registers that head for 24 hours. You can submit while CI is running.
Check the run if the command loses its reply. GitHub handles scheduling,
admission and merge after registration. Only a merged PR and matching
[Dev source](.github/workflows/dev-source.yml) receipt confirm delivery.

All agents use this entry point. Never push directly to dev, use the merge
button or `gh pr merge`, or run a parallel update loop. Remove `review:agent`
and mark the PR as a draft to park it. A new SHA needs fresh review and a new
request. After a failure, inspect CI or the admission run before resubmitting.
If the queue asks for a fresh dev sync, use
`node scripts/dev-queue.cjs --sync PR_NUMBER HEAD_SHA` and review the new
head. If a reviewed PR is behind and the queue reports a failed Validation
Source, inspect the original run. When its event base differs from the
tested merge parent, use the same `--sync` command. It verifies the failed
run and requests one branch update. Review the new head, run CI again and
submit it separately. The failed snapshot cannot be admitted.
A changed CI attempt after a grant needs a fresh head. If dev moved
after admission, an unchanged, authorized head can enter a new integration.
Only that integration can earn a fresh grant against the new base.

The [scheduler](.github/workflows/dev-schedule.yml) runs when a request, CI
or Dev source finishes. A five-minute schedule recovers missed events.
Waiting for individual checks or review never reserves a turn. Eligible
requests run in registration order. An integration can hold the queue for
up to 30 minutes while CI runs. After that, unrelated requests may proceed
while those members finish testing. A grant waits up to two minutes for
GitHub to report a clean merge. After ten minutes it loses priority.
An interrupted clean merge still needs every authorization and CI check
when the scheduler resumes.

#### Combine reviewed changes

The scheduler collects up to five compatible green heads for 90 seconds
after the first becomes eligible. It creates one integration PR with
the current dev and reviewed heads as parents. A single eligible change
behind dev can use the same path without changing the reviewed branch.
The queue reconstructs the exact changes from Git objects. Members must
edit separate regular files. For a file changed on dev, a clean text merge
must also preserve the reviewed changes and surrounding context. Deletions,
renames, workflow changes and queue controls land separately. Failed groups
yield to smaller groups or individual acceptance.

Each member and the integration PR must pass full feature CI. A changed
head, request, review, CI attempt or base invalidates the integration.
The [admission workflow](.github/workflows/dev-queue.yml) alone writes
the required queue check. The [dev ruleset](.github/dev-queue.ruleset.json)
requires a merge PR, resolved threads and four strict GitHub Actions checks
with no bypass actors. The scheduler verifies the resulting parents and
tested tree. `node scripts/dev-source.cjs latest` reports the source and
each member's original CI run.

After scheduling, the queue App closes its own obsolete integration PRs
once every original member commit is an ancestor of the current dev tip.
It checks the signed integration commit, manifest and parents, then reads
dev and the PR again before closing. Drafts and partially delivered
batches stay open. CI failure or a timeout alone never triggers closure.
Cleanup lists open PRs separately so it can still run if the admission
snapshot exceeds 100 PRs. The scheduler log links the original members.
Branches are left intact.

#### Operate the scheduler

Install the private Bamboo Dev Queue bigduu App only on this repository
with Contents and Pull requests write access. Store `BAMBOO_QUEUE_PRIVATE_KEY`
in the `bamboo-dev-queue` environment restricted to branch `dev`. Set repository
variable `BAMBOO_QUEUE_CLIENT_ID` to its client ID after the workflows land.
The scheduler runs code from protected dev. The App writes integration
branches, opens PRs and merges through normal branch protection so both PR
CI and dev push verification run. To roll back, stop active scheduling and
unset the variable. This restores the original local queue for new commands.

### Freeze the release scope

Check `node scripts/dev-source.cjs latest` and confirm the source contains the
intended features. Create `release/<SHA>` at
that exact accepted commit. Keep the source fixed while the release is built.
Reserve an unused version and use the same version and source for the tag and
all published artifacts. Source manifests may keep `0.0.0`; stamp the final
version in the disposable publishing checkout.

### Build and publish

Build each required platform binary once, package the existing frontend and
publish the release artifacts. The release workflow does not rerun Unit or E2E.
Reuse successful original artifacts when retrying an infrastructure failure;
never rebuild a successful output merely because a different job needs it.
If product code or a test needs a fix, return to a feature branch, merge the fix
into `dev`, and cut a new release.

### Promote to main

After the release succeeds, review and merge its stable source into `main`.
Record the version, tag and published artifacts with the promotion. Main does
not run another product build or test suite.

### Validate a fixed snapshot

A manual test run is for diagnosis on the chosen feature source. It does not
replace the required feature PR checks or authorize a release.

### Automatic main publication

The previous Main-CI publisher is a historical release path. The new release
workflow owns publication; preserve existing tags and signed receipts for their
original recovery procedures. During the changeover, verify which workflow is
installed before dispatching a release.

### Manual and Zenith publication

Use Bamboo's existing release environment and publishing credentials only in
the release workflow. Zenith records the chosen revisions and versions; it does
not start a second Bamboo build. Do not put publishing credentials in feature
jobs or replace an immutable published artifact.

## Additional Notes

### Issue and Pull Request Labels

- `bug` - Something isn't working
- `enhancement` - New feature or request
- `documentation` - Improvements or additions to documentation
- `good first issue` - Good for newcomers
- `help wanted` - Extra attention is needed
- `wontfix` - This will not be worked on

## CI/CD Setup

### Existing Workflows

- Bamboo Review runs the agent in read-only headless mode over a PR diff and
  posts one comment naming the reviewed base and head commits. The review
  itself lives in the reusable workflow
  `bigduu/reusables/.github/workflows/review.yml`, called with `workflow_call`.
  Collaborators with write access can comment `@bamboo review` on a PR or
  dispatch the workflow with a PR number. The `review:needed` label blocks
  queue admission without starting a review. The endpoint, model and token are the
  `BAMBOO_REVIEW_BASE_URL`, `BAMBOO_REVIEW_MODEL` repository variables and the
  `BAMBOO_REVIEW_API_KEY` secret, so any OpenAI-compatible provider can be
  used. Each run is bounded by rounds and tokens, and the diff is fetched for
  the exact base and head commits instead of from the PR's own checkout.
- Feature CI runs Unit/E2E and the applicable native-platform checks on a PR to
  `dev`, with one automatic owner for each test selection.
- The release workflow reserves the version, builds the required binaries and
  publishes their original artifacts once.
- Main keeps stable code and version information without repeating product
  tests or compilation. Documentation and distribution jobs reuse published or
  retained artifacts where available.

Read [CI and publication flow](docs/releases/ci-publication-flow.md) for commands,
frontend acceptance and recovery. Existing workflows stay in force until their
replacement has been merged and installed.

### Badge URLs

After workflows run, badges resolve to:

- CI: `https://github.com/bigduu/Bamboo-agent/actions/workflows/ci.yml`
- Documentation: `https://github.com/bigduu/Bamboo-agent/actions/workflows/docs.yml`
- GitHub Pages: `https://bigduu.github.io/Bamboo-agent/`
- docs.rs: `https://docs.rs/bamboo-agent` (built automatically after publishing to crates.io)

### Setup Checklist

1. Submit the feature PR to `dev` and check its Unit/E2E results.
2. Confirm the release workflow and existing `bamboo-release` environment are
   installed before cutting a release.
3. Verify the published version, tag and assets before promoting to `main`.

## E2E Testing

```bash
# Run all e2e tests
cargo test --test e2e

# Run specific test
cargo test --test e2e test_health_endpoint
```

Tests cover all API endpoints (chat, execute, events, sessions, tasks, respond, metrics, MCP, health). Each test is isolated using actix-web's in-memory test framework.

### Adding E2E tests

1. Create `tests/e2e/new_endpoint.rs`
2. Use `create_test_app()` helper from `common`
3. Add the module to `tests/e2e/mod.rs`

## Questions?

Feel free to open an issue with the question label or start a discussion on GitHub.

---

Thank you for contributing!
