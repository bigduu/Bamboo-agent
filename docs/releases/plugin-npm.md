# Publishing official Bamboo plugins

Use **Publish Bamboo plugins to npm** (`publish-plugins.yml`) on protected
`dev`. Each run prepares one fixed npm version from a signed upstream release.

| Input | Upstream | Public package |
| --- | --- | --- |
| `nova` | [Nova v0.3.1](https://github.com/bigduu/Nova/releases/tag/v0.3.1) | `@bigduu/nova-plugin@0.3.1` |
| `jiandu` | [Jiandu v0.8.0](https://github.com/bigduu/Jiandu/releases/tag/v0.8.0) | `@bigduu/jiandu-plugin@0.8.0` |

Check release availability before staging. A missing release, invalid Ed25519
signature or a platform archive that disagrees with the signed manifest stops
preparation. No job builds native binaries or runs the packaged plugin.

1. Run `verify` (the default). Inspect the workflow artifact containing the npm
   tarball and `receipt.json`. The packer installs offline with lifecycle scripts
   disabled and checks the installed bytes and executable bits.
2. For a new package, run `stage` with the `bamboo-release` environment's
   `BAMBOO_NPM_STAGE_TOKEN`. The token must allow staging under `@bigduu`.
   Approve the staged package on npm after checking the name and version.
   The workflow waits up to 30 minutes for the registry to return the prepared
   SHA-512 integrity. If approval arrives later, rerun to confirm the same bytes.
3. For direct `publish`, configure the package's npm Trusted Publisher for
   `bigduu/Bamboo-agent`, workflow `publish-plugins.yml`, environment
   `bamboo-release`. This operation uses GitHub OIDC with provenance.
   Publication skips an existing version only when its registry integrity matches.
   Investigate any mismatch before choosing a new version.

Each npm package preserves `bundle.tar.gz`, `bundle.tar.gz.sig`, the signed
bundle's `plugin.json`, documentation and skills, and the executables under
`bin/<platform>/`. Its root `package.json` has no scripts or dependencies.
The macOS Nova application and OS permissions remain separate setup steps.
