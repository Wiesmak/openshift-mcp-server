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
Decline and cancel never grant permission. Do not retry a completed write.
Unsupported clients retain the configured `confirmation_fallback`.
Set it to `"deny"` when approval is mandatory.

## One decision per protected write

For MRTR forms, keep both tool and Kubernetes rules enabled. For
`resources_create_or_update`, `resources_delete`, `resources_scale` with
a requested scale, `pods_run` and `pods_delete`, the server evaluates
the tool policy first and carries any matching messages to the Kubernetes
write validator. The form combines the applicable rules for that request.
Either layer alone still requires approval. Discovery and preparatory reads
can run first and remain subject to their own access and confirmation rules.
Legacy sessions keep the original checks. Exec, Helm and external service
tools keep their entry check. Separate reads, write targets and license
acceptance can each require a decision.

For a batch of direct writes, the server runs validation locally up to the
point of dispatch for each request before sending any writes. After all
decisions, it rechecks the ordered requests and approvals during execution.
An API failure can still leave partial changes. Split batches that exceed
the round limit or depend on an earlier object becoming available.

## What is shown

The form identifies the tool, HTTP method and resource path. The preview
summarizes submitted fields. Admission changes, defaulting and removal of
omitted fields during server-side apply are outside this comparison.
For tool-protected applies to core ConfigMaps and apps/v1 Deployments,
StatefulSets and ReplicaSets, the server attempts a GET as the same caller.
If the read needs its own confirmation or is unavailable, the form shows
only the requested settings. A changed comparison resource version invalidates
the answer. Scale updates reuse the required scale read.

* ConfigMap previews identify added or changed keys. Only recognized log
  levels for `LOG_LEVEL`, `log_level`, `logLevel` and `log-level` are visible.
  Other values and binary data are redacted. Keep secrets out of identifiers,
  key names and configured policy messages.
* Workload previews can show replica counts, container field names and the
  privileged flag. Secret bodies, commands, environment values, query strings,
  unknown fields and undecodable bodies are never printed as raw data.
* Redaction applies to the confirmation form. It does not sanitize tool
  arguments, normal tool results or independent diagnostics.

## Operational limits

* Each opaque continuation is single-use, expires five minutes after the
  first prompt and is bound to the caller credentials, method, arguments,
  default target, client, configuration and ordered questions. Kubernetes
  validation also binds the method, URL, content type and request payload,
  including redacted fields and deletion options.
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
