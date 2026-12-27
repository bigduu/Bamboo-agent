Use isolated worktrees in owning repos. Prefer redesign to patches.
Review each head independently. With explicit merge permission, run node scripts/dev-queue.cjs --land PR_NUMBER HEAD_SHA once from current trusted dev. GitHub schedules acceptance and merge. No polling or parallel sync loops (CONTRIBUTING.md).
For #791 use one cumulative dev PR, local review, no GitHub Codex review.
