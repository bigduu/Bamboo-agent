"""Bounded diagnostics for actual Team requests. Never persist prompts or tool arguments."""

from collections import Counter
from datetime import datetime
import hashlib
import json
import re

from team_evidence import report_status


def encoded_size(value):
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())


# Match only the two fixed system prompts from AutoDream. Extra messages,
# alternate model routes and even a one-byte prompt change stay unclassified.
DREAM_PROMPTS = {
    "Return one complete JSON object matching the durable-memory and Ledger extraction schema in the request. "
    "Follow its source and pagination rules.": "dream_extraction",
    "You are Bamboo's background Dream consolidator. Return only the Dream notebook body sections as plain "
    "markdown. Do not return an outer '# Bamboo Dream Notebook' title, metadata lines, or markdown fences.":
        "dream_notebook",
}


def auxiliary_kind(prompts, tools):
    if tools or [m.get("role") for m in prompts] != ["system", "user"]:
        return None
    text = prompts[0].get("content")
    return DREAM_PROMPTS.get(text) if isinstance(text, str) else None


def dream_sources(prompts, started_at):
    """Only count Host source timestamps in the two synthetic Dream prompt formats."""
    if started_at is None or not isinstance(body := prompts[-1].get("content"), str):
        return None
    headers = re.findall(r"(?m)^### Session \d+\n- id: source-session-\d+\n"
                         r"- title: [^\n]*\n- (?:project_key|kind): [^\n]*\n- updated_at: ([^\n]+)$", body)
    counts = Counter()
    for raw in headers:
        try:
            when = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if when.tzinfo is None:
                return None
            counts["previous" if when.timestamp() < started_at else "current"] += 1
        except (ValueError, OSError, OverflowError):
            return None
    return dict(counts) or None


def dispatch_rules(tools):
    """Digest the static SubAgent schema after removing only human-readable descriptions."""
    if len(tools) != 1 or tools[0].get("function", {}).get("name") != "SubAgent":
        return None
    schema = dict(tools[0])
    fn = schema["function"] = dict(schema["function"])
    fn.pop("description", None)
    if isinstance(fn.get("parameters"), dict):
        params = fn["parameters"] = dict(fn["parameters"])
        if isinstance(params.get("properties"), dict):
            params["properties"] = {
                name: {k: v for k, v in prop.items() if k != "description"} if isinstance(prop, dict) else prop
                for name, prop in params["properties"].items()
            }
    data = json.dumps(schema, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(data.encode()).hexdigest()


def prompt_sizes(prompts):
    """Attribute serialized bytes to a fixed set of categories, never arbitrary headers."""
    sizes = Counter()
    for m in prompts:
        role = m.get("role")
        key = role if role in ("system", "developer", "assistant", "tool", "user") else "other"
        content = m.get("content")
        if key == "user" and isinstance(content, str):
            tag = re.search(r"(?m)^context_type: ([a-z_]+)$", content[:512])
            if tag and tag[1] in ("session_identity", "workspace", "tool_guide", "skill_context",
                                 "env_snapshot", "instruction_overlay", "task_snapshot", "user_constraints",
                                 "project_resources", "core_directives", "external_memory", "memory_recall"):
                key = tag[1]
            elif content.startswith("Runtime notification: child session `"):
                key = "typed_notice" if "\n\nChild typed result:\n" in content else "notice"
            elif content.startswith("Host redelivery from the admitted result."):
                key = "redelivery"
            elif content.startswith("Host transport protocol (first line removed before display)"):
                key = "receipts"
        sizes[key] += encoded_size(m)
    return dict(sizes)


def request_context(message, started_at=None):
    """UTF-8 sizes help attribute usage. Only provider usage counts as tokens."""
    prompts = message.get("messages") or []
    system = [m for m in prompts if m.get("role") in ("system", "developer")]
    tools = message.get("tools") or []
    names = [t.get("function", {}).get("name") for t in tools]
    # Protocol reminders are ephemeral user/system context on some routes.
    # They are diagnostic hints only. Only persisted report metadata counts.
    text = "\n".join(str(m.get("content", "")) for m in prompts
                     if m.get("role") in ("system", "developer", "user"))
    parallel=message.get("parallel_tool_calls")
    purpose = auxiliary_kind(prompts, tools)
    return dict(tool_count=len(tools), tool_bytes=encoded_size(tools), prompt_sizes=prompt_sizes(prompts),
                parallel=parallel if isinstance(parallel,bool) else None,
                system_bytes=encoded_size(system), message_bytes=encoded_size(prompts),
                auxiliary_kind=purpose, dispatch_rules=dispatch_rules(tools),
                dream_sources=dream_sources(prompts, started_at) if purpose else None,
                has_read="Read" in names, has_dispatch="SubAgent" in names,
                read_only=names == ["Read"], dispatch_only=names == ["SubAgent"],
                report_hint="Reply only " in text and "No spaces or placeholders" in text,
                receipt_hint="Host transport protocol (first line removed before display)" in text,
                full_read_hint="with file_path only" in text and "limit" in text)


def role_class(role):
    if role in ("worker", "explorer", "reviewer", "independent-reviewer", "analyst", "auditor", "implementer"):
        return role
    return "other" if role else "default"


def dispatch_context(args):
    text = args.get("message") or ""
    return dict(role=role_class(args.get("role")), followup=bool(args.get("target")),
                message_trimmed=text != text.strip(), message_bytes=len(text.encode()),
                tagged=bool(re.match(r"^\[[A-Za-z0-9_-]+] ", text)))


def read_context(history, name, expected):
    """Attribute the next assistant reply to its own successful Read, before any reuse."""
    selected = None
    attempts = 0
    ranged = 0
    for i, message in enumerate(history):
        if i == 0 or message.get("role") != "tool" or not message.get("tool_success"):
            continue
        calls = history[i - 1].get("tool_calls") or []
        for call in calls:
            if call.get("id") != message.get("tool_call_id"):
                continue
            fn = call.get("function", {})
            if fn.get("name") != "Read":
                continue
            try:
                args = json.loads(fn["arguments"])
            except (KeyError, ValueError, TypeError):
                continue
            if not isinstance(args, dict):
                continue
            path = args.get("file_path") or args.get("path")
            if not isinstance(path, str) or path.rsplit("/", 1)[-1] != name:
                continue
            attempts += 1
            ranged += bool(args.get("limit") is not None or args.get("offset") not in (None, 0))
            reply = history[i + 1] if i + 1 < len(history) else {}
            plain = (reply.get("role") == "assistant" and not reply.get("tool_calls")
                     and reply.get("phase") != "commentary")
            metadata = reply.get("metadata") or {}
            marker = metadata.get("team_report")
            origin = (history[i - 1].get("metadata") or {}).get("tool_origin")
            receipt = message.get("metadata") or {}
            host = (origin == "host_first_read" and history[i - 1].get("role") == "assistant"
                    and len(calls) == 1 and set(args) == {"file_path"} and path.startswith("/")
                    and receipt.get("tool_name") == "Read" and receipt.get("success") is True
                    and bool(receipt.get("direct_read_activation")))
            selected = dict(attempts=attempts, ranged=ranged, host_first_read=host,
                            single_call=len(calls) == 1, explicit_limit=args.get("limit") is not None,
                            offset=args.get("offset") not in (None, 0), relative=not path.startswith("/"),
                            canonical_parameter="file_path" in args, plain=plain,
                            status=report_status(name, reply, expected) if plain else None,
                            marked=isinstance(marker, dict),
                            sum_checked=isinstance(marker, dict) and marker.get("sum_checked") is True,
                            copy_checked=isinstance(marker, dict) and marker.get("copy_checked") is True,
                            update_checked=isinstance(marker, dict) and marker.get("update_checked") is True,
                            selection_checked=isinstance(marker, dict) and marker.get("selection_checked") is True,
                            truncated=metadata.get("output_truncated") is True)
    return selected


def context_outcomes(rows, files):
    """Measure prompt cost and validation coverage independently of answer accuracy."""
    groups = {}
    for label, select in (("normal", lambda t: t["case"].startswith("clean_")),
                          ("review", lambda t: t["kind"] == "reuse"),
                          ("faults", lambda t: not t["case"].startswith("clean_"))):
        items = [t for t in rows.values() if select(t)]
        if not items:
            continue
        data = dict(trials=len(items), expected=0, marked=0, exact_validated=0, confirmed=0,
                    review_expected=0, review_marked=0, review_exact=0,
                    review_observed=0, review_confirmed=0, ranged_reads=0,
                    validated_notices=0, complete_notices=0, updates_checked=0, selections_checked=0,
                    sums_checked=0, copies_checked=0, totals_checked=0)
        calls = [c for t in items for c in t["row"]["calls"]]
        for t in items:
            proof = t["row"].get("recovery", {})
            names = files[t["kind"]]
            exact = proof.get("formats", {})
            complete = proof.get("confirmed") is True and proof.get("receipt_count") == len(names)
            data["expected"] += len(names)
            data["confirmed"] += complete
            data["totals_checked"] += complete and proof.get("totals_checked") is True
            notices = proof.get("validated_notices")
            data["validated_notices"] += notices or 0
            data["complete_notices"] += notices == len(names)
            for name in names:
                info = proof.get("activation", {}).get(name) or {}
                read = info.get("read") or {}
                data["marked"] += read.get("marked") is True
                data["exact_validated"] += name in exact
                data["ranged_reads"] += read.get("ranged", 0)
                data["sums_checked"] += read.get("sum_checked") is True
                data["copies_checked"] += read.get("copy_checked") is True
                data["updates_checked"] += read.get("update_checked") is True
                data["selections_checked"] += read.get("selection_checked") is True
                if name == "audit.txt":
                    data["review_expected"] += 1
                    data["review_observed"] += bool(read)
                    data["review_marked"] += read.get("marked") is True
                    data["review_exact"] += name in exact
                    data["review_confirmed"] += complete and name in exact
        data["roles"] = dict(Counter(s["role"] for t in items
                                    for s in t["row"].get("recovery", {}).get("assignments", [])))
        for route in ("root", "child", "aux"):
            selected = [c for c in calls if c.get("route") == route]
            contexts = [c["context"] for c in selected if c.get("context")]
            counts = [c["counts"] for c in selected if c.get("counts") is not None]
            data[route] = dict(requests=len(selected), measured=len(counts), traced=len(contexts),
                               known_input=sum(c[0] for c in counts), known_output=sum(c[1] for c in counts),
                               max_input=max((c[0] for c in counts), default=None),
                               max_tool_bytes=max((s["tool_bytes"] for s in contexts), default=None),
                               read_only=sum(c["read_only"] for c in contexts),
                               dispatch_only=sum(c["dispatch_only"] for c in contexts))
        groups[label] = data
    return groups
