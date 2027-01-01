package mrtr_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/containers/kubernetes-mcp-server/internal/mrtr"
	"github.com/containers/kubernetes-mcp-server/pkg/api"
)

type RoundTripSuite struct {
	suite.Suite
	cfg     *int
	target  string
	handler mcp.MethodHandler
	req     *mcp.CallToolRequest
	prompt  *api.ElicitParams
	writes  atomic.Int32
}

func TestRoundTrip(t *testing.T) { suite.Run(t, new(RoundTripSuite)) }

func (s *RoundTripSuite) SetupTest() {
	s.cfg = new(int)
	s.target = "cluster"
	s.writes.Store(0)
	s.prompt = &api.ElicitParams{Message: "Apply change?"}
	s.req = &mcp.CallToolRequest{Extra: &mcp.RequestExtra{Header: http.Header{"Authorization": {"Bearer caller"}}}, Params: &mcp.CallToolParamsRaw{
		Name: "apply", Arguments: json.RawMessage(`{"n":9007199254740993,"name":"one"}`),
		Meta: mcp.Meta{
			mcp.MetaKeyProtocolVersion:    "2026-07-28",
			mcp.MetaKeyClientCapabilities: map[string]any{"elicitation": map[string]any{"form": map[string]any{}}},
		},
	}}
	s.handler = s.middleware()(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		turn := mrtr.FromContext(ctx)
		if turn == nil {
			return &mcp.CallToolResult{}, nil
		}
		answer, err := turn.Elicit(ctx, s.prompt)
		if err != nil {
			return nil, err
		}
		if answer.Action != api.ElicitActionAccept {
			return &mcp.CallToolResult{IsError: true}, nil
		}
		s.writes.Add(1)
		return &mcp.CallToolResult{}, nil
	})
}

func (s *RoundTripSuite) middleware() mcp.Middleware {
	return mrtr.Middleware(func() *int { return s.cfg }, func() string { return s.target })
}

func (s *RoundTripSuite) call() (*mcp.CallToolResult, error) {
	result, err := s.handler(s.T().Context(), "tools/call", s.req)
	if err != nil {
		return nil, err
	}
	return result.(*mcp.CallToolResult), nil
}

func (s *RoundTripSuite) ask() *mcp.ElicitParams {
	r, err := s.call()
	s.Require().NoError(err)
	s.Require().NotEmpty(r.RequestState)
	s.Require().Len(r.InputRequests, 1)
	s.Empty(r.Content)
	s.Zero(s.writes.Load())
	s.req.Params.RequestState = r.RequestState
	s.req.Params.InputResponses = mcp.InputResponseMap{"confirm": &mcp.ElicitResult{Action: "accept"}}
	return r.InputRequests["confirm"].(*mcp.ElicitParams)
}

func (s *RoundTripSuite) TestSingleUse() {
	q := s.ask()
	s.Equal("form", q.Mode)
	s.Nil(q.Meta)
	s.req.Params.Arguments = json.RawMessage(`{"name":"one", "n":9007199254740993}`)
	_, err := s.call()
	s.NoError(err)
	_, err = s.call()
	s.Error(err)
	s.Equal(int32(1), s.writes.Load())
}

func (s *RoundTripSuite) TestInvalidRetry() {
	for name, change := range map[string]func(){
		"no state":         func() { s.req.Params.RequestState = "" },
		"other token":      func() { s.req.Extra.Header.Set("Authorization", "Bearer different") },
		"changed number":   func() { s.req.Params.Arguments = json.RawMessage(`{"n":9007199254740992,"name":"one"}`) },
		"other tool":       func() { s.req.Params.Name = "delete" },
		"new config":       func() { s.cfg = new(int) },
		"new target":       func() { s.target = "other" },
		"different prompt": func() { s.prompt.Message = "Delete?" },
		"downgrade":        func() { s.req.Params.Meta[mcp.MetaKeyProtocolVersion] = "2025-11-25" },
		"missing answer":   func() { s.req.Params.InputResponses = nil },
		"not elicitation":  func() { s.req.Params.InputResponses["confirm"] = &mcp.ListRootsResult{} },
		"extra answer":     func() { s.req.Params.InputResponses["x"] = &mcp.ElicitResult{Action: "accept"} },
		"unknown action":   func() { s.req.Params.InputResponses["confirm"] = &mcp.ElicitResult{Action: "ok"} },
	} {
		s.Run(name, func() {
			s.SetupTest()
			s.ask()
			change()
			_, err := s.call()
			s.Error(err)
			s.Zero(s.writes.Load())
		})
	}
}

func (s *RoundTripSuite) TestExpired() {
	synctest.Test(s.T(), func(t *testing.T) {
		s.ask()
		time.Sleep(6 * time.Minute)
		_, err := s.call()
		require.Error(t, err)
		require.Zero(t, s.writes.Load())
	})
}

func (s *RoundTripSuite) TestConcurrentRetry() {
	s.ask()
	done := make(chan error, 2)
	ctx := s.T().Context()
	for range 2 {
		go func() { _, err := s.handler(ctx, "tools/call", s.req); done <- err }()
	}
	a, b := <-done, <-done
	s.NotEqual(a == nil, b == nil)
	s.Equal(int32(1), s.writes.Load())
}

func (s *RoundTripSuite) TestOpenAI() {
	for _, action := range []string{"accept", "decline", "cancel", "empty"} {
		s.Run(action, func() {
			s.SetupTest()
			caps := s.req.Params.Meta[mcp.MetaKeyClientCapabilities].(map[string]any)
			caps["extensions"] = map[string]any{"openai/elicitation": map[string]any{"form": map[string]any{}}}
			q := s.ask()
			data, err := json.Marshal(q.RequestedSchema)
			s.Require().NoError(err)
			s.JSONEq(`{"type":"object","properties":{}}`, string(data))
			schema := q.Meta["openai/elicitation"].(map[string]any)["requestedSchema"].(map[string]any)
			s.Equal("decision", schema["x-openai-accept-options-property"])
			answer := &mcp.ElicitResult{Action: action}
			if action == "accept" {
				answer.Content = map[string]any{"decision": "approve"}
			}
			if action == "empty" {
				answer.Action = "accept"
			}
			s.req.Params.InputResponses["confirm"] = answer
			result, err := s.call()
			if action == "empty" {
				s.Error(err)
			} else {
				s.Require().NoError(err)
				s.Equal(action != "accept", result.IsError)
			}
			s.Equal(action == "accept", s.writes.Load() == 1)
		})
	}
}

func (s *RoundTripSuite) TestIncompleteCapabilities() {
	for _, caps := range []string{
		`{}`,
		`{"extensions":{"openai/elicitation":{"form":{}}}}`,
		`{"elicitation":{"form":{}},"extensions":{"openai/elicitation":{}}}`,
		`{"elicitation":{"url":{}}}`,
	} {
		s.req.Params.Meta[mcp.MetaKeyClientCapabilities] = json.RawMessage(caps)
		_, err := s.call()
		s.ErrorIs(err, api.ErrElicitationNotSupported)
	}
}

func (s *RoundTripSuite) TestRequiredField() {
	s.prompt.RequestedSchema = &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{"name": {Type: "string"}}, Required: []string{"name"}}
	s.ask()
	_, err := s.call()
	s.Error(err)
	s.Zero(s.writes.Load())
}

func (s *RoundTripSuite) TestNoRestartAfterWrite() {
	h := s.middleware()(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		req := httptest.NewRequestWithContext(ctx, http.MethodPut, "https://cluster/api/v1/configmaps/example", nil)
		if err := mrtr.BeforeWrite(req); err != nil {
			return nil, err
		}
		_, err := mrtr.FromContext(ctx).Elicit(ctx, s.prompt)
		return nil, err
	})
	_, err := h(s.T().Context(), "tools/call", s.req)
	s.ErrorContains(err, "partial changes")
}

func (s *RoundTripSuite) TestLegacyPassThrough() {
	s.req.Params.Meta[mcp.MetaKeyProtocolVersion] = "2025-11-25"
	r, err := s.call()
	s.Require().NoError(err)
	s.Empty(r.InputRequests)
	s.Empty(r.RequestState)
}
