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

Open a pull request against `dev`. Link the issue in the description, explain
the change and list the tests you ran. Keep issue numbers out of the title.
Include a regression test for a bug fix and update affected documentation.
Follow the [Rust style guidelines](#code-style) and end files with a newline.
For visible changes, include a screenshot or recording when useful.

### Fork pull requests

Maintainers and agents use the following process for external contributions.
GitHub runs [CI](.github/workflows/ci.yml) and enforces required checks.
A maintainer reviews the change and authorizes the merge. Once authorized,
the agent handling the PR should monitor CI, resolve failures and merge when
the reviewed revision passes. GitHub auto-merge is disabled.

1. **Review the contribution.** Confirm the target is `dev`, record the fork,
   branch and head SHA, and review the diff independently. Use automated checks
   to flag risk and inspect changes to workflows, build scripts, dependencies,
   credentials and permissions before running fork code. Resolve findings and
   run the [affected tests](#testing-guidelines) in isolation.
2. **Preserve the original PR.** If the author allows maintainer edits, push
   scoped fixes and regression tests to their PR branch without rewriting
   their commits. Otherwise request changes from the author. Review new commits
   before proceeding. Never expose repository secrets to fork code.
3. **Approve CI for the reviewed revision.** First-time contributors may see
   `action_required`. Verify the run belongs to this PR and head before approving
   it. A new push can require another run approval. This grants permission to run
   CI only. It does not approve the code or authorize merging.
4. **Wait for the current checks.** Keep the branch up to date with `dev`.
   If either side moves, inspect the delta, refresh the branch as needed and
   verify CI on the new merge snapshot. Require `Test`, `E2E Tests` and
   `Feature Unit and E2E`. Only the [docs-only route](scripts/ci-change-scope.cjs)
   may skip the last check. Wait for pending jobs and investigate missing ones.
   Report failing jobs and fix them on the PR branch. Never bypass protection.
5. **Merge and verify.** Once authorized, recheck the head SHA, current base,
   review status and mergeability. Use a merge commit with the expected head
   SHA to preserve authorship. If anything changed, return to review. Verify
   that remote `dev` contains the reviewed head and the merge commit has the
   tested tree. Check the linked issue and report the merge and CI links.

## Development Setup

### Prerequisites

- Rust 1.97 or later
- Cargo
- Node.js for frontend staging and test scripts
- Git

### Setting Up Your Development Environment

1. Fork and clone the repository:
   ```bash
   git clone https://github.com/YOUR_USERNAME/Bamboo-agent.git
   cd Bamboo-agent
   ```

2. Create a branch from the integration branch for your changes:
   ```bash
   git checkout dev
   git pull --ff-only
   git checkout -b feature/my-new-feature
   ```

3. Build the project:
   ```bash
   node scripts/frontend-package.cjs stage
   cargo build --locked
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

### Project Structure

The [workspace manifest](Cargo.toml) lists the crates under
[`core`](crates/core/), [`infra`](crates/infra/), [`engine`](crates/engine/) and
[`app`](crates/app/). See the [crate architecture](docs/architecture-crates.md)
for dependency direction and [the CLI entry point](src/bin/bamboo.rs) for commands.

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

See the [CI and publication guide](docs/releases/ci-publication-flow.md) for commands,
frontend acceptance and recovery.

### Feature and dev

Open a feature PR to `dev`. Run and fix its Unit and E2E tests before merging.
Keep each test selection with one CI owner and reuse compatible build output;
separate operating systems or feature configurations may need separate output.
Record the actual source and results, and resolve review findings before merging.

### Freeze the release scope

After the relevant features are accepted into `dev`, create `release/<SHA>` at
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

## E2E Testing

```bash
# Run all e2e tests
cargo test --test e2e_tests

# Run specific test
cargo test --test e2e_tests test_health_returns_ok
```

The [E2E suite](tests/e2e/) exercises API routes through the Actix Web test harness.

### Adding E2E tests

1. Create `tests/e2e/new_endpoint.rs`
2. Use `create_test_app()` helper from `common`
3. Add the module to `tests/e2e/mod.rs`

## Questions?

Feel free to open an issue with the question label or start a discussion on GitHub.

---

Thank you for contributing!
