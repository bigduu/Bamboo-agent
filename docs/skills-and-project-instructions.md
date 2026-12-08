# Skills and project instructions

Bamboo rescans skills when its skill store starts or is explicitly refreshed. Sources use this
precedence when the same skill id appears more than once (highest first):

1. `<workspace>/.bamboo/skills[-<mode>]`
2. `${BAMBOO_DATA_DIR}/projects/<project-id>/skills[-<mode>]`
3. `~/.bamboo/skills[-<mode>]`
4. `~/.agents/skills/**/SKILL.md`
5. installed plugin skills

Mode-specific Bamboo directories override their generic sibling. Same-tier collisions keep the
first deterministic discovery result and emit a warning. Invalid, unreadable, or missing skills
are logged and skipped without preventing other skills from loading. Discovery never follows
directory symlinks.

Legacy repository workflow files in `<workspace>/.bamboo/workflows/*.md` are
discovered read-only and appear in the workflow catalog with `legacy: true`
and `migration_status: "available"`. Plugin `workflows/*.md` files use the
same adapter in place; installation never copies them into the user's global
workflow directory. A legacy file without a description receives a placeholder
description and is explicit/manual-only, never automatically invoked.

Builtin workflows are cloned through
`POST /api/v1/bamboo/workflow-catalog/<id>/clone`. Bamboo writes the bundle in
the private same-filesystem `.workflow-clone-txn` directory, journals bounded
`prepared -> stage_bound -> staged -> complete` transitions, and publishes it
with an atomic no-replace rename. An exact retry resumes every fully journaled
phase; ambiguous partial state or an identity mismatch fails closed without
mutating it. A concurrent target wins unchanged after Bamboo durably records `aborted`.
If a completed clone directory is later deleted, Bamboo records `retired`
before starting a bounded replacement epoch; a different directory generation
at the public name is never retired, adopted, or deleted.

Migration is an explicit transaction through
`POST /api/v1/bamboo/workflow-catalog/<id>/migrate`, using a trusted session id
to resolve the source and canonical target layer. A user source under
`${BAMBOO_DATA_DIR}/workflows` migrates to `${BAMBOO_DATA_DIR}/skills`; a
Workspace legacy source owned by an assigned Project migrates to that
Project's `skills` directory. Unassigned legacy sessions retain the bounded
Workspace `.bamboo/skills` compatibility target. Publication reuses the same
private staging, fsync, and atomic no-replace transaction as builtin clone.

The source is never modified or deleted by migration, an existing target is
never overwritten, and an exact repeat returns `already_migrated` without
rewriting later user edits. Migrated `SKILL.md` metadata records
`original_source`, the accepted source revision/content digest, and
`legacy_source_removal_boundary: lotus-119-complete`. That boundary means the
source compatibility path may be removed only after `bigduu/Lotus#119` is
complete and consumers have moved to the canonical catalog; this endpoint
does not remove it. The optional request `description` replaces the
placeholder, otherwise the bundle remains manual-only. The public catalog
reports one canonical `migration_status: "migrated"` entry and retains the
read-only adapter only as a shadowed diagnostic, never as a duplicate row.

[Claude Code Skills and legacy custom-command compatibility](https://code.claude.com/docs/en/slash-commands)
remain rooted in `.claude/skills` and `<workspace>/.claude/commands`; Bamboo
does not introduce or label a `.claude/workflows` convention. Repository
Skills also follow the documented
[Codex Skill bundle model](https://learn.chatgpt.com/docs/build-skills).

For repository instructions Bamboo finds the nearest Git workspace boundary and reads applicable
files from that root down to the active workspace directory. In each directory it reads
`AGENTS.md`, `CLAUDE.md`, then `AGENT.md` when present. Use `AGENTS.md` when writing new repository
instructions. Root rules are injected first and deeper rules later, so the most specific scope can
refine the repository defaults. Without a Git boundary Bamboo reads only the active workspace
directory. Files above the Git workspace and symlinked instruction files are ignored. A Git
worktree has its own `.git` boundary and receives the same checked-out repository instructions.
This context is assembled by the shared runtime prompt path used by both primary and child agents.

## Local Skill installation integrations

On the same machine, send `GET /api/v1/bamboo/skills/local-install-target` to the
Bamboo Host selected by the user. Version 1 responds with
`{"schema_version":1,"skills_dir":"<absolute global Skill directory>","linked_bundles":"unsupported"}`.
The directory comes from the running Host's effective configuration, including
its selected data directory. Do not infer it from the integration process's
environment or create a directory from a failed, ambiguous, or remote lookup.

This read-only endpoint uses the usual Bamboo access checks and is for native
loopback clients, not browser Origins, forwarded requests, or the inference API.
The response is not cacheable. `unsupported` means the Host does not register
linked bundles; an integration must not report a symlink installation as usable.
