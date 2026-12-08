# Local Magpie provider setup

The staged Magpie integration can register a dedicated provider and, if
explicitly asked, replace the Host's configured default chat model. It uses the
same revision and credential transaction as Bamboo provider settings, but never
replaces the provider section supplied by another caller.

These settings routes are for a **direct local request to a selected Bamboo
Host**. They reject forwarded and cross-origin requests. A protected Bamboo
listener requires its usual settings authentication. A Magpie inference key
never authenticates a Bamboo settings request. The integration accepts a literal
loopback Magpie gateway with an explicit port; remote gateways and automatic
Host discovery are not supported here.

## Connect

Read the `revision` from `GET /api/v1/bamboo/config/provider-settings`, then
`POST /api/v1/bamboo/settings/magpie/connect`:

```json
{
  "expected_revision": 12,
  "gateway_origin": "http://127.0.0.1:3425",
  "protocol": "responses",
  "routing": "reported_native",
  "model": "vendor/model-name",
  "gateway_key": "<Magpie inference key, required only for a new instance>",
  "use_for_chat": true
}
```

- The supported settings plans are Responses, Anthropic Messages, and Gemini.
  Chat Completions fails before staging rather than silently falling back to
  Responses (Bamboo #3803).
- `routing` is either `reported_native` or `allow_gateway_translation`
  according to the user's selection and Magpie's model catalog. It records the
  client's explicit choice, not an independent verification of Magpie's
  upstream behavior. Bamboo's requested wire protocol does not change.
- For `anthropic`, supply a positive `max_output_tokens` from the catalog or an
  explicit configuration. A missing cap never produces an invented default.
- `use_for_chat` defaults to false. Setting it to true requires an existing
  explicit Bamboo chat model binding and the already-enabled explicit
  provider/model capability. It does not opt into or migrate those settings.
  Other explicitly configured model bindings are unchanged; purposes that
  already inherit chat can follow the new chat default.
- The response supplies `revision`, `provider_instance_id`, and
  `chat_binding` (`bound` or `not_requested`). The ID identifies an immutable
  protocol/model selection: choosing another model creates or reuses another
  instance instead of changing the route of existing session references. A
  repeat selection reuses its instance. An existing credential cannot be
  replaced through this operation.
- Repeating a change with a stale revision is a conflict. Re-read the settings
  and surface the conflict; do not automatically reacquire a chat binding that
  an operator has changed.

## Disconnect chat

`POST /api/v1/bamboo/settings/magpie/disconnect` with a current
`expected_revision` and the exact `provider_instance_id` from Connect.

The response reports `restored` if the integration still owned the chat
binding, `preserved_operator_change` if it did not, or `not_owned` for an
already released binding. A failed restore leaves the ownership record intact.
The provider and credential are intentionally retained
(`provider_retained: true`, `credential_action: unchanged`,
`may_still_route: true` when enabled) because persisted Sessions or Projects may still
reference them. This operation does **not** revoke a Magpie key or prove the
provider has no references. Retire residual providers separately once their
references have been reviewed.

Provider settings other than the integration-owned instance and, when claimed,
the explicit chat binding are left alone. A model change in Magpie's existing
npm package does not yet call these endpoints automatically.
