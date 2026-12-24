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
