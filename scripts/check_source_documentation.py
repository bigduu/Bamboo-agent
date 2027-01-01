#!/usr/bin/env python3
"""Keep implementation plans and dated audits out of newly tracked prose."""

import argparse
import os
from pathlib import PurePosixPath
import re
import subprocess
import sys


PROSE_SUFFIXES = frozenset({
    ".adoc", ".asciidoc", ".doc", ".docx", ".markdown", ".md", ".mdc", ".mdown",
    ".mdwn", ".mdx", ".mkd", ".mkdn", ".odt", ".org", ".pdf", ".rst",
    ".rtf", ".text", ".txt", ".wiki",
})
PROSE_NAMES = frozenset({
    "adr", "audit", "design", "plan", "proposal", "readme", "report",
    "rfc", "roadmap", "todo",
})
DOCUMENT_DIRECTORIES = frozenset({
    "audits", "design", "doc", "docs", "documentation", "plans", "reports",
})
LEGAL_NAMES = frozenset({
    "COPYING", "COPYRIGHT", "LICENCE", "LICENSE", "LICENSE-APACHE", "LICENSE-MIT",
    "NOTICE", "THIRD_PARTY_NOTICES",
})
ROOT_CONTROLS = frozenset({
    "AGENTS.md", "CHANGELOG.md", "CODE_OF_CONDUCT.md", "CONTRIBUTING.md", "README",
    "README.md", "README.zh-CN.md", "SECURITY.md", "SUPPORT.md",
    ".github/CODE_OF_CONDUCT.md", ".github/CONTRIBUTING.md",
    ".github/pull_request_template.md", ".github/SECURITY.md", ".github/SUPPORT.md",
})
GITHUB_TEMPLATE = re.compile(r"\.github/(?:ISSUE_TEMPLATE|PULL_REQUEST_TEMPLATE)/[^/]+\.md")
# Built-in skills and finite manuals are read by the host skill loader.
# Package README paths belong to their distribution entry points.
OWNED_DOCUMENTS = (
    "browser-runtime/README.md",
    "crates/infra/bamboo-litellm-llms-types/README.md",
    "docs/product-manual.md",
    "npm/README.md",
    "sdk/README.md",
    "sdk/python/README.md",
)
OWNED_PATTERNS = (
    re.compile(r"builtin_skills/[^/]+/SKILL\.md"),
    re.compile(r"builtin_skills/[^/]+/(?:agents|references)/.+\.md"),
    re.compile(r"crates/infra/bamboo-skills/assets/[^/]+/SKILL\.md"),
    re.compile(r"crates/infra/bamboo-skills/assets/[^/]+/references/.+\.md"),
    re.compile(r"crates/infra/bamboo-skills/src/named_agents/builtin/[^/]+\.md"),
    re.compile(r"crates/infra/bamboo-plugin/examples/[^/]+/skills/[^/]+/SKILL\.md"),
)


ROOT_INSTRUCTION_LIMIT = 256
AGENT_CONTROL_NAMES = frozenset({".cursorrules", ".windsurfrules"})
AGENT_CONTROL_DIRECTORIES = frozenset({
    ".agent", ".agents", ".claude", ".codex", ".cursor",
})


def git(*args):
    return subprocess.check_output(["git", *args])


def is_prose(path):
    suffix = path.suffix.lower()
    agent_control = (
        path.name.lower() in AGENT_CONTROL_NAMES
        or any(part.lower() in AGENT_CONTROL_DIRECTORIES for part in path.parts[:-1])
    )
    return agent_control or suffix in PROSE_SUFFIXES or (
        not suffix
        and (path.parts[0].lower() in DOCUMENT_DIRECTORIES or path.name.lower() in PROSE_NAMES)
    )


def is_owned_document(filename, path):
    legal_name = path.stem.upper() if path.suffix.lower() in {".md", ".txt"} else path.name.upper()
    return (
        legal_name in LEGAL_NAMES
        or filename in ROOT_CONTROLS
        or filename in OWNED_DOCUMENTS
        or GITHUB_TEMPLATE.fullmatch(filename) is not None
        or any(pattern.fullmatch(filename) for pattern in OWNED_PATTERNS)
    )


def rejected_additions(base, candidate):
    # Disabling rename detection checks each new destination, including copies.
    added = git(
        "diff", "--no-renames", "--no-ext-diff", "--name-only", "--diff-filter=A",
        "-z", base, candidate, "--",
    )
    rejected = []
    for entry in added.split(b"\0"):
        if entry:
            filename = os.fsdecode(entry)
            path = PurePosixPath(filename)
            if is_prose(path) and not is_owned_document(filename, path):
                rejected.append(filename)
    return rejected


def root_instruction_error(base, candidate):
    before = git("ls-tree", "-l", base, "--", "AGENTS.md")
    after = git("ls-tree", "-l", candidate, "--", "AGENTS.md")
    if before == after:
        return None

    metadata = after.split(b"\t", 1)[0].split()
    if not metadata or metadata[0] not in {b"100644", b"100755"}:
        return "A changed AGENTS.md must be a regular tracked file."

    size = int(metadata[3])
    if size > ROOT_INSTRUCTION_LIMIT:
        return f"AGENTS.md is {size} bytes; the root context budget is {ROOT_INSTRUCTION_LIMIT}."
    return None


def commit(ref):
    return git("rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").decode().strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("candidate")
    parser.add_argument("--pr-head", help="Require an actual merge of BASE and this PR head.")
    args = parser.parse_args()
    try:
        candidate = commit(args.candidate)
        if args.pr_head:
            parents = git("show", "-s", "--format=%P", candidate).decode().split()
            # A stale event SHA can be absent from a depth-two checkout. Never
            # substitute the actual parent for the event's required base.
            if (len(parents) == 2 and parents[1] == args.pr_head
                    and re.fullmatch(r"[0-9a-f]{40}", args.base) and parents[0] != args.base):
                parser.error("Stale PR event base.")
        base = commit(args.base)
        if args.pr_head and parents != [base, commit(args.pr_head)]:
            parser.error("The checkout does not match the pull request's base and head.")
        rejected = rejected_additions(base, candidate)
        instruction_error = root_instruction_error(base, candidate)
    except subprocess.CalledProcessError as error:
        parser.error(f"Cannot inspect the candidate Git tree (Git exit {error.returncode}).")

    if instruction_error:
        print(instruction_error, file=sys.stderr)

    if rejected:
        print("Source documentation admission rejected newly tracked prose:", file=sys.stderr)
        for filename in rejected:
            print(f"  {filename!r}", file=sys.stderr)
        print(
            "Put implemented behavior in code and executable tests. File one Issue in its "
            "owning repository for each independently testable capability still to implement.",
            file=sys.stderr,
        )
    if rejected or instruction_error:
        return 1
    print("Source documentation admission passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
