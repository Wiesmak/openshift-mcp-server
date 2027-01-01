# Multi-round-trip elicitation

For MCP 2026-07-28 and later, tools, prompts and resources can request input
by returning an `input_required` result. Earlier clients continue to use
session-based elicitation.

## Client behavior

Use the same `/mcp` endpoint for both protocols. The command routes requests
with the modern `MCP-Protocol-Version` header to the stateless SDK transport,
including `server/discover`. The configured `stateless` setting still applies
to legacy clients. Embedded servers can use `Server.StreamableHTTPHandler()`
to serve both generations.

Send the protocol version, client info and capabilities in the request
`_meta` as required by MCP. Advertise `elicitation.form` for standard forms.
For [OpenAI forms](https://github.com/openai/mcp-extensions/blob/main/docs/spec.md#multi-round-trip-elicitation)
also advertise `extensions["openai/elicitation"].form`. The core schema is
then an empty object schema. The actual schema is in the elicitation
parameters under `_meta["openai/elicitation"].requestedSchema`.

For each `input_required` response, present the message and form to the
user. Repeat the original call with the returned `requestState` and
`inputResponses` keyed by the supplied input ID. OpenAI approval buttons
require an explicit `decision` of `approve` with the accept action.
Decline and cancel never grant permission. A tool-level rule and a matching
Kubernetes rule can require separate user decisions. Do not retry a completed
write. Unsupported clients retain the configured `confirmation_fallback`.
Set it to `"deny"` when approval is mandatory.

## Operational limits

* Each opaque continuation is single-use, expires five minutes after the
  first prompt and is bound to the caller credentials, method, arguments,
  default target, client, configuration and ordered questions. Kubernetes
  validation also binds the method, URL and request payload passed to validators.
* The server keeps up to 1024 pending continuations in memory. Route all
  rounds to the same process. Restarts, a configuration reload or a change
  in credentials can require starting over. Keep verbose protocol logs
  private because they may include form data.
* The handler runs again on each round. Ask for input before side effects.
  If a Kubernetes write has already been dispatched, a subsequent prompt
  fails instead of replaying the write. Check for partial changes and split
  multi-resource operations into individual calls. There are at most ten
  rounds. Elicitation is a client-mediated user interaction. Continue to
  enforce authentication, RBAC and server-side validation.

Run `go test ./internal/mrtr` for the state and validation tests and
`go test -run TestMRTR ./pkg/mcp` for Streamable HTTP and envtest coverage.
