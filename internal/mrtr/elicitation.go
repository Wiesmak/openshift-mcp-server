package mrtr

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/containers/kubernetes-mcp-server/pkg/api"
)

const extension = "openai/elicitation"

var errPending = errors.New("waiting for elicitation input")

type answer struct {
	challenge [32]byte
	response  *mcp.ElicitResult
}

// Turn is shared by the tool-level and Kubernetes HTTP-level validators. A
// Kubernetes client may wrap, translate or swallow a transport error, so the
// middleware reads the pending question here instead of matching error text.
type Turn struct {
	mu sync.Mutex
	pending
	name     string
	caps     *mcp.ClientCapabilities
	index    int
	question *mcp.ElicitParams
	failed   error
	wrote    bool
	denied   bool
}

// FromContext returns nil for legacy or non-MCP requests.
func FromContext(ctx context.Context) *Turn {
	t, _ := ctx.Value(requestKey{}).(*Turn)
	return t
}

type operation struct {
	PreviousVersion                string
	Method, URL, Path, ContentType string
	Body                           [32]byte
	title, preview                 string
	confirmed                      bool
}

// WithOperation scopes an approval to the actual API endpoint and payload,
// even when two validators happen to have identical configured messages.
func WithOperation(req *http.Request, body []byte) context.Context {
	ctx := req.Context()
	if FromContext(ctx) == nil {
		return ctx
	}
	existing, _ := ctx.Value(comparisonKey{}).(map[string]any)
	metadata, _ := existing["metadata"].(map[string]any)
	version, _ := metadata["resourceVersion"].(string)
	return context.WithValue(ctx, operationKey{}, &operation{
		PreviousVersion: version,
		Method:          req.Method, URL: req.URL.String(), Path: req.URL.EscapedPath(), Body: sha256.Sum256(body),
		ContentType: req.Header.Get("Content-Type"), preview: preview(req, body),
	})
}

// BeforeWrite refuses writes after an unresolved confirmation. Once a write
// has been dispatched we cannot safely restart this handler for another round.
func BeforeWrite(req *http.Request) error {
	t := FromContext(req.Context())
	if t == nil || req.Method == http.MethodGet || req.Method == http.MethodHead {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.question != nil {
		return errPending
	}
	batch, _ := req.Context().Value(stepKey{}).(*step)
	if t.failed != nil || t.denied || (batch == nil && t.index != len(t.answers)) {
		return errInvalid
	}
	op, _ := req.Context().Value(operationKey{}).(*operation)
	if RequiresConfirmation(req.Context()) {
		if op == nil || !op.confirmed || op.Method != req.Method || op.URL != req.URL.String() || (t.wrote && batch == nil) {
			return errInvalid
		}
		op.confirmed = false
	}
	if batch != nil {
		if op == nil {
			return errInvalid
		}
		if batch.preflight {
			batch.validated, batch.answers = op, t.index
			return errPlanned
		}
		if batch.validated == nil || *batch.validated != *op || batch.answers != t.index {
			return errInvalid
		}
		batch.validated = nil
	}
	t.wrote = true
	return nil
}

// Elicit either consumes the next matching answer or suspends the request.
// Only responses to a previous server-issued challenge may satisfy a gate.
func (t *Turn) Elicit(ctx context.Context, params *api.ElicitParams) (*api.ElicitResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failed != nil {
		return nil, t.failed
	}
	if t.question != nil {
		return nil, errPending
	}
	if t.denied {
		return nil, errInvalid
	}
	question, button, err := t.buildQuestion(params)
	if err != nil {
		return nil, err
	}
	if params.URL == "" && (params.RequestedSchema == nil || len(params.RequestedSchema.Properties) == 0) {
		if op, ok := ctx.Value(operationKey{}).(*operation); ok {
			target := op.Method + " " + op.Path
			summary := target + op.preview
			if op.title != "" {
				summary = op.title + op.preview + "\n\n" + target
			}
			question.Message = summary + "\n" + question.Message
		} else if info, ok := ctx.Value(toolKey{}).(*toolInfo); ok {
			question.Message += info.summary
		}
	}
	data, err := json.Marshal([]any{ctx.Value(operationKey{}), question})
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(data)
	if t.index < len(t.answers) {
		a := t.answers[t.index]
		if a.challenge != digest || !validResponse(params, a.response, button) {
			t.failed = errInvalid
			return nil, t.failed
		}
		t.index++
		t.denied = a.response.Action != api.ElicitActionAccept
		if button {
			return &api.ElicitResult{Action: a.response.Action}, nil
		}
		return &api.ElicitResult{Action: a.response.Action, Content: a.response.Content}, nil
	}
	if t.wrote {
		t.failed = errors.New("cannot resume after a Kubernetes write; check for partial changes and split the operation")
		return nil, t.failed
	}
	if t.index >= maxRounds {
		t.failed = errors.New("too many confirmation rounds")
		return nil, t.failed
	}
	t.question = question
	t.challenge = digest
	return nil, errPending
}

func emptySchema() map[string]any {
	return map[string]any{"type": "object", "properties": map[string]any{}}
}

// OpenAI forms carry the actual schema in _meta. Use an explicit approval
// action for zero-field confirmations so a host ignoring _meta cannot approve
// a write by submitting an empty form.
func (t *Turn) buildQuestion(params *api.ElicitParams) (*mcp.ElicitParams, bool, error) {
	if t.caps == nil || t.caps.Elicitation == nil {
		return nil, false, api.ErrElicitationNotSupported
	}
	q := &mcp.ElicitParams{Message: params.Message}
	if params.URL != "" || params.ElicitationID != "" {
		if t.caps.Elicitation.URL == nil {
			return nil, false, api.ErrElicitationNotSupported
		}
		q.Mode, q.URL, q.ElicitationID = "url", params.URL, params.ElicitationID
		return q, false, nil
	}
	if t.caps.Elicitation.Form == nil {
		return nil, false, api.ErrElicitationNotSupported
	}
	q.Mode = "form"
	q.RequestedSchema = emptySchema()
	empty := params.RequestedSchema == nil || len(params.RequestedSchema.Properties) == 0
	if !empty {
		q.RequestedSchema = params.RequestedSchema
	}
	raw, advertised := t.caps.Extensions[extension]
	if !advertised {
		return q, false, nil
	}
	ext, _ := raw.(map[string]any)
	if form, ok := ext["form"].(map[string]any); !ok || form == nil {
		return nil, false, api.ErrElicitationNotSupported
	}
	schema := q.RequestedSchema
	if empty {
		q.Message = t.name + " — " + params.Message
		schema = map[string]any{
			"type": "object",
			"properties": map[string]any{"decision": map[string]any{
				"type": "string", "oneOf": []map[string]string{{"const": "approve", "title": "Approve"}},
			}},
			"required":                         []string{"decision"},
			"x-openai-accept-options-property": "decision",
		}
	}
	q.Meta = mcp.Meta{extension: map[string]any{"requestedSchema": schema}}
	q.RequestedSchema = emptySchema()
	return q, empty, nil
}

func validResponse(params *api.ElicitParams, r *mcp.ElicitResult, button bool) bool {
	switch r.Action {
	case api.ElicitActionDecline, api.ElicitActionCancel:
		return len(r.Content) == 0
	case api.ElicitActionAccept:
		if button {
			return len(r.Content) == 1 && r.Content["decision"] == "approve"
		}
		if params.RequestedSchema == nil || len(params.RequestedSchema.Properties) == 0 {
			return len(r.Content) == 0
		}
		resolved, err := params.RequestedSchema.Resolve(&jsonschema.ResolveOptions{})
		return err == nil && resolved.Validate(r.Content) == nil
	default:
		return false
	}
}
