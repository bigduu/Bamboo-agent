# Shared delivery workflow

- [Submit a reviewed head to the dev queue](../CONTRIBUTING.md#coordinate-dev-updates)
- [Bamboo release process](../CONTRIBUTING.md#release-process)
- [Release commands and recovery](releases/ci-publication-flow.md)
- [Feature workflow](../.github/workflows/ci.yml) and [policy tests](../scripts/ci-policy.test.cjs)
- [Delivery tracker](https://github.com/bigduu/Zenith/issues/399)
- [Archived delivery workflow](https://github.com/bigduu/Bamboo-agent/blob/cf923ce5642a88e54caf10dbdae4132371e0f734/docs/delivery-workflow.md)

The cargo-deny action and live SSH fixture use [the same image helper](../scripts/ci-base-image.sh).
Keep the upstream digest pins when changing registry sources. Run
`node --test scripts/ci-policy.test.cjs` and `bash scripts/run-russh-live.sh`
when changing this path. Validate `deny.toml` against the bundled cargo-deny
version when updating the action commit.
