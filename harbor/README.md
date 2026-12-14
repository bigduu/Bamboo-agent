# Bamboo on Harbor

Use this directory as an [ACP source project](https://docs.harborframework.com/hosted-harbor/custom-agents).
Harbor runs Python 3.12 with the frozen uv lock. The launcher downloads the
Linux x86_64 or aarch64 executable for the release in `harbor-agent.json`,
checks the decompressed SHA-256, and replaces itself with `bamboo acp`.
The sandbox needs HTTPS access to GitHub release assets. Pinning the source
commit pins the launcher and its release selection. It does not build that commit.
Update the manifest version and both digests together when changing releases.

## Hosted job

Use the following agent in the Hub job configuration. Replace the commit
and model, then select the appropriate inference secret or relay for your job.
Validate the job with `dry_run: true` before starting compute.

```json
{
  "name": "acp",
  "source": {
    "type": "github",
    "repo": "bigduu/Bamboo-agent",
    "ref": "<commit>",
    "path": "harbor",
    "manifest": "harbor-agent.json"
  },
  "model_name": "openai/<model>"
}
```

For one Terminal-Bench 2.1 trial, use dataset `terminal-bench/terminal-bench-2-1`
with `ref` set to `"6"`, `task_names` set to `["*fix-git"]` and one sample.
The launcher uses `HOSTED_INFERENCE_TOKEN` and, when provided,
`HOSTED_INFERENCE_URL` for OpenAI-compatible inference. Provider-qualified
model IDs other than `openai/...` require a configured gateway. A hosted sandbox
cannot reach the Docker host on your laptop.

## Local job

In [the local sample](../docs/benchmarks/harbor-bamboo.yaml), keep the ACP SDK
constraint, remove the binary mount, and replace `agents[0].kwargs` with

```yaml
source:
  repo_url: https://github.com/bigduu/Bamboo-agent.git
  ref: "<commit>"
  source_dir: harbor
  manifest_path: harbor-agent.json
```

Set the task path, model, and sandbox-accessible OpenAI-compatible endpoint.
Pass `BAMBOO_OPENAI_API_KEY` through the environment. Harbor supplies
`ACP_RUNNER_REQUESTED_MODEL`, with `BAMBOO_OPENAI_MODEL` as a fallback.
Bamboo runs in auto permission mode with high reasoning effort and saves
per-prompt artifacts under `/logs/agent/bamboo`. Use disposable sandboxes.

Run offline tests from the repository root with
`python3.12 -B -m unittest discover -s harbor` and `uv lock --check --directory harbor`.
