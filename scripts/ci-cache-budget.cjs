const { execFileSync } = require("node:child_process")
const { TARGETS } = require("./sidecar-release.cjs")

const MiB = 1024 ** 2
const feature = "feature-configurations-Linux-"
const writers = [
  ["agent-tests-0", feature + "agent-Linux-", 768],
  ["server-settings", feature + "server-Linux-", 576],
  ["agent-tests-3", feature + "agent-jammy-Linux-", 864],
  ["packages-4", feature + "packages-4-Linux-", 832],
  ["lint", "ci-lint-Linux-", 512],
  ["msrv", "ci-msrv-1.97-Linux-", 576],
  ["aarch64-pc-windows-msvc", "arm64-frontend-aarch64-pc-windows-msvc-", 928],
  ["aarch64-unknown-linux-gnu", "arm64-frontend-aarch64-unknown-linux-gnu-", 896],
]

function cacheWriters({ total_count, actions_caches: caches }) {
  if (!Array.isArray(caches) || caches.length !== total_count) return []
  const occupied = new Set()
  const reservedTargets = new Set(TARGETS)
  const releaseReserveGiB = 4
  let available = (10 - releaseReserveGiB) * 1024 * MiB
  for (const { key, ref, size_in_bytes: size } of caches) {
    if (!Number.isSafeInteger(size) || size <= 0) return []
    available -= size
    if (ref !== "refs/heads/dev") continue
    for (const target of reservedTargets) {
      if (key.startsWith("v0-rust-bamboo-executable-deps-v3-" + target + "-")) {
        available += Math.min(size, (target.includes("windows") ? 896 : 704) * MiB)
        reservedTargets.delete(target)
      }
    }
    for (const [writer, prefix] of writers) {
      if (key.startsWith("v0-rust-bamboo-" + prefix)) occupied.add(writer)
    }
  }
  const allowed = []
  for (const [writer, , estimateMiB] of writers) {
    if (occupied.has(writer) || available < estimateMiB * MiB) continue
    available -= estimateMiB * MiB
    allowed.push(writer)
  }
  return allowed
}

if (require.main === module) {
  let allowed = []
  try {
    const inventory = execFileSync("gh", ["api", "repos/{owner}/{repo}/actions/caches?per_page=100"],
      { encoding: "utf8", timeout: 15000 })
    allowed = cacheWriters(JSON.parse(inventory))
  } catch {
    console.warn("::warning::Cache inventory unavailable. Continuing with read-only caches.")
  }
  console.error("Allowed CI cache writers:", allowed.join(", ") || "none")
  console.log("writers=" + JSON.stringify(allowed))
}

module.exports = { cacheWriters }
