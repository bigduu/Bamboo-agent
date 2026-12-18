# MCP client ownership and migration

Bamboo uses the official [Rust MCP SDK (`rmcp`)](https://github.com/modelcontextprotocol/rust-sdk). The dependency starts at 3.5.0, and `Cargo.lock` fixes the exact tested version. Protocol upgrades should update that dependency and run the interop/regression gates; do not add a second Bamboo protocol implementation.

`rmcp` owns JSON-RPC framing and dispatch, protocol versions and discovery with legacy initialization fallback, subscriptions and acknowledgement checks, cancellation messages, child-process transport, and Streamable HTTP routing/session/stream behavior.

Bamboo owns configuration, decrypted credentials and proxy policy, permission filtering, tool aliases and schema validation, runtime publication/fencing, operation deadlines, reconnect/health policy, and conversion into agent-facing results. These are application contracts rather than an MCP implementation. The SDK response cache is disabled so health probes and catalog refreshes observe current server failures.

## Supported connections

- `stdio`: uses the SDK child-process transport, with Bamboo's configured command, arguments, environment and working directory.
- `streamable_http`: uses the SDK Streamable HTTP transport, with Bamboo's configured HTTP client and headers. SSE response streams within this transport are managed by the SDK.

The retired two-endpoint `sse` transport and its configuration/API/plugin variants are removed. Explicit `sse` configurations are rejected. URL-only remote configurations now select Streamable HTTP. This is a breaking update: obtain the server's Streamable HTTP endpoint and replace old configurations; Bamboo keeps no SSE migration adapter.

For a remote server, use an explicit transport in the JSON configuration:

```json
{
  "mcpServers": {
    "remote-tools": {
      "url": "http://localhost:3000/mcp",
      "transport_kind": "streamable_http"
    }
  }
}
```

Embedded consumers constructing transports directly now use SDK transports with `McpProtocolClient::new(transport)` followed by `initialize(timeout_ms)`. The old `McpTransport`, `StdioTransport`, `SseTransport`, `StreamableHttpTransport` and hand-written wire-model exports are removed. `bamboo_mcp::rmcp` re-exports the SDK for those consumers. `McpServerManager` and its configuration-facing API remain the integration boundary for normal applications.

## Initialization diagnostics and reload outcomes

Initialization failures include a hashed `server_id`, `phase`, transport kind,
`error_kind`, and a bounded `error_reason`/`error_summary`. HTTP status and JSON-RPC
codes are included when available. `legacy_fallback` identifies a failed legacy
initialization fallback without discarding its typed underlying cause.

`startup_stage` distinguishes `transport_setup`, `initialize`, and `tools_list`.
Catalog failures after a successful handshake are diagnosed at the same boundary,
with a tool-discovery summary and any available typed status/code metadata.
Process-start `NotFound` is reported as `process_path_not_found`: it can mean a
missing executable, interpreter or working directory, not necessarily the command
itself. Diagnostic messages never include those configured path values.

These explanations come from SDK, HTTP and OS error categories, not from
formatting or truncating arbitrary server messages. Authentication challenges,
URLs, process arguments, response bodies and remote error data do not enter
operational diagnostics. Public client error values remain unchanged.

Reload outcomes distinguish two existing publication boundaries:

- A legacy MCP mutation rejected during staging reports `reload_outcome=rejected`
  and `config_applied=false`; neither the durable configuration nor the previous
  runtime generation is replaced.
- If configuration was already applied but MCP runtime initialization fails,
  health and strict error responses explicitly describe a **partial** reload.
  The last-known-good MCP runtime and catalog remain installed. Operational logs
  report `reload_outcome=partial` and `mcp_runtime_applied=false`.

Best-effort configuration updates may still return the saved configuration under
their existing contract. Check the MCP section health/application diagnostics
for runtime convergence; a saved configuration is not proof that every runtime
effect succeeded. No configuration response envelope or publication policy changes.

## Validation

Run `cargo test --locked -p bamboo-mcp --all-targets`, locked dependency metadata, formatting and Clippy, then the affected workspace suite. The interop suite exercises a real SDK server over byte-stream and Streamable HTTP transports, a historical initialization-only wire fixture, pagination, subscriptions, structured arrays/null, remote errors, and cancellation reaching the server before disconnect. Existing manager tests also run a real legacy stdio subprocess and preserve runtime publication/authority contracts.
