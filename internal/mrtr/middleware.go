// Package mrtr bridges synchronous MCP handlers and multi-round-trip input
// requests (SEP-2322). Each retry runs the regular handler and validators again.
// No goroutine or Kubernetes connection is held while a user considers a prompt.
package mrtr

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/containers/kubernetes-mcp-server/pkg/klogutil"
)

const (
	maxPending = 1024
	maxRounds  = 10
	lifetime   = 5 * time.Minute
)

var errInvalid = &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid, changed or expired elicitation response; start a new request"}

type requestKey struct{}
type operationKey struct{}

type request interface {
	mcp.Request
	ProtocolVersion() string
	ClientCapabilities() *mcp.ClientCapabilities
	ClientInfo() *mcp.Implementation
}

// Keep opaque, single-use state on the server. Never trust a client-supplied
// transcript or expose arguments, credentials or form answers in requestState.
type pending struct {
	generatedName string
	binding       [32]byte
	config        any // pointer identity invalidates pending requests on reload
	expires       time.Time
	answers       []answer
	challenge     [32]byte
}

type store struct {
	mu      sync.Mutex
	entries map[string]pending
}

func (s *store) put(p pending) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for k, v := range s.entries {
		if !now.Before(v.expires) {
			delete(s.entries, k)
		}
	}
	if len(s.entries) >= maxPending || !now.Before(p.expires) {
		return "", errors.New("elicitation capacity exceeded or request expired")
	}
	id := rand.Text()
	s.entries[id] = p
	return id, nil
}

func (s *store) take(id string, binding [32]byte, config any) (pending, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.entries[id]
	if !ok || p.config != config || p.binding != binding || !time.Now().Before(p.expires) {
		return pending{}, false
	}
	delete(s.entries, id)
	return p, true
}

// Middleware installs an independent continuation store per MCP server.
func Middleware[T any](configuration func() *T, defaultTarget func() string) mcp.Middleware {
	states := store{entries: make(map[string]pending)}
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, raw mcp.Request) (mcp.Result, error) {
			req, ok := raw.(request)
			if !ok || !mcp.HasParams(raw) {
				return next(ctx, method, raw)
			}
			var name, state string
			var responses mcp.InputResponseMap
			var args any
			switch p := req.GetParams().(type) {
			case *mcp.CallToolParamsRaw:
				name, state, responses = p.Name, p.RequestState, p.InputResponses
				args = p.Arguments
			case *mcp.GetPromptParams:
				name, state, responses = p.Name, p.RequestState, p.InputResponses
				args = p.Arguments
			case *mcp.ReadResourceParams:
				name, state, responses = p.URI, p.RequestState, p.InputResponses
			default:
				return next(ctx, method, raw)
			}
			retry := state != "" || responses != nil
			if req.ProtocolVersion() < "2026-07-28" {
				if retry {
					return nil, errInvalid
				}
				return next(ctx, method, raw)
			}
			turn := &Turn{caps: req.ClientCapabilities(), name: name}
			cfg := configuration()
			target := defaultTarget()
			if retry {
				key, err := bind(req, method, name, target, args)
				if err != nil {
					return nil, err
				}
				p, valid := states.take(state, key, cfg)
				response, ok := responses["confirm"].(*mcp.ElicitResult)
				if !valid || len(responses) != 1 || !ok || response == nil {
					return nil, errInvalid
				}
				turn.pending = p
				// Don't retain arbitrary response metadata across rounds.
				turn.answers = append(turn.answers, answer{challenge: p.challenge, response: &mcp.ElicitResult{
					Action: response.Action, Content: response.Content,
				}})
			}
			result, err := next(context.WithValue(ctx, requestKey{}, turn), method, raw)
			turn.mu.Lock()
			defer turn.mu.Unlock()
			if turn.failed != nil {
				return nil, turn.failed
			}
			if turn.index != len(turn.answers) {
				return nil, errInvalid
			}
			if turn.question == nil {
				return result, err
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if !retry {
				key, bindErr := bind(req, method, name, target, args)
				if bindErr != nil {
					return nil, bindErr
				}
				turn.binding = key
				turn.config = cfg
				turn.expires = time.Now().Add(lifetime)
			}
			id, saveErr := states.put(turn.pending)
			if saveErr != nil {
				return nil, saveErr
			}
			inputs := mcp.InputRequestMap{"confirm": turn.question}
			klogutil.FromContext(ctx).V(1).Info("MCP input required", "method", method, "protocol", req.ProtocolVersion(),
				"mode", turn.question.Mode, "openai", turn.question.Meta != nil, "round", turn.index+1)
			switch method {
			case "tools/call":
				return &mcp.CallToolResult{InputRequests: inputs, RequestState: id}, nil
			case "prompts/get":
				return &mcp.GetPromptResult{InputRequests: inputs, RequestState: id}, nil
			default:
				return &mcp.ReadResourceResult{InputRequests: inputs, RequestState: id}, nil
			}
		}
	}
}

// Canonicalize JSON object ordering without rounding large integer arguments.
// The protocol is sessionless. Bind to the caller, not a transient TCP session
// or JSON-RPC ID, which can change between rounds.
func bind(req request, method, name, target string, args any) ([32]byte, error) {
	if raw, ok := args.(json.RawMessage); ok && len(raw) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var parsed any
		if err := dec.Decode(&parsed); err != nil {
			return [32]byte{}, err
		}
		args = parsed
	}
	var auth, custom, user string
	if extra := req.GetExtra(); extra != nil {
		auth = extra.Header.Get("Authorization")
		custom = extra.Header.Get("Kubernetes-Authorization")
		if extra.TokenInfo != nil {
			user = extra.TokenInfo.UserID
		}
	}
	data, err := json.Marshal([]any{method, name, target, args, auth, custom, user, req.ProtocolVersion(), req.ClientInfo(), req.ClientCapabilities()})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(data), nil
}
