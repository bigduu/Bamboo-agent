# Tool discovery and replay

A provider can replay a valid tool search even if the tool has since changed.
Bamboo checks execution eligibility separately, against the current session
and tool catalog.

## OpenAI client discovery records

The local transcript item can store one definition receipt per direct function,
in output order. Each receipt covers the original host ToolSchema and the
exact function JSON produced for Responses. Conversion can discard constraints
such as a root oneOf. Two different host definitions may therefore look
identical on the wire.

Bamboo uses the existing canonical JSON encoding and SHA-256 with a distinct
domain for these receipts. Object key order has no effect. Array order, nulls,
descriptions, execution names and nested constraints are significant. The
receipt is local consistency evidence. It does not authenticate a writer.

Only completed host-generated client outputs can carry receipts. The receipt
format requires an explicit description (which may be empty), object parameters,
strict set to false and defer_loading set to true. Namespace members and
alternate projections need their own validation before they can be supported.
The provider sees only the original payload.

The item ID includes any receipts and the group ID includes the item IDs.
Old records without receipts retain their original serialization and IDs.
Older binaries that recompute IDs from payloads alone may reject new records.
Back up sessions before downgrading.

## Admission after a search

The runner starts from the tools this session may use. For an OpenAI client
search it reads the active route's replayable groups in order. For each exact
name, the latest result must match both the live definition and its current
Responses projection. A historical result with no receipt still replays.
Search again to use that tool. Switching routes, dropping a group or resetting
the native context removes the corresponding evidence.

A hosted search can return partial descriptors alongside a function call.
Only that response can use them, and the current function must still match
the one offered to the server. Ordinary calls never enable a function.

Compatibility providers already retain complete definitions in successful
discovery results. Each changed definition now gets a fresh admission marker
so pruning an earlier result does not erase a subsequent discovery. Older
sessions that only marked the first occurrence still work while that evidence
is available. A retained discovery pair can span a native context reset.

Scoped Skill and Workflow results retain their resource guidance. A narrowed
result cannot authorize the unrestricted gateway. Discover the complete tool
before using a broader definition. Explicit Skill activation and the current
catalog's selection rules still apply.

These checks apply at round boundaries. They do not lock a registry during
execution. Anthropic discovery and full-catalog mode are unchanged.
