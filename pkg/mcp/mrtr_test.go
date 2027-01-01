package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/suite"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/containers/kubernetes-mcp-server/internal/test"
)

type MRTRSuite struct{ BaseMcpSuite }

func TestMRTR(t *testing.T) { suite.Run(t, new(MRTRSuite)) }

func (s *MRTRSuite) start() {
	s.Require().NoError(toml.Unmarshal([]byte(`
confirmation_fallback = "deny"
read_only = false
disable_destructive = false
[[confirmation_rules]]
tool = "resources_create_or_update"
message = "Apply resource?"
[[confirmation_rules]]
verb = "patch"
kind = "ConfigMap"
message = "Patch ConfigMap?"
[[confirmation_rules]]
verb = "get"
kind = "ConfigMap"
name = "protected"
message = "Read protected?"
[[confirmation_rules]]
verb = "patch"
kind = "Pod"
message = "Patch Pod?"
[[confirmation_rules]]
tool = "resources_scale"
message = "Scale?"
[[confirmation_rules]]
tool = "resources_delete"
message = "Delete resource?"
[[confirmation_rules]]
verb = "delete"
kind = "ConfigMap"
message = "Delete ConfigMap?"
[[confirmation_rules]]
tool = "pods_list"
message = "List pods?"
`), s.Cfg))
	s.InitMcpClient()
}

func (s *MRTRSuite) TestLocalhostProtection() {
	s.start()
	server := httptest.NewServer(s.mcpServer.StreamableHTTPHandler())
	defer server.Close()
	for _, version := range []string{"2025-11-25", "2026-07-28"} {
		req, err := http.NewRequestWithContext(s.T().Context(), http.MethodPost, server.URL+"/mcp", nil)
		s.Require().NoError(err)
		req.Host = "untrusted.example"
		req.Header.Set("MCP-Protocol-Version", version)
		resp, err := server.Client().Do(req)
		s.Require().NoError(err)
		s.NoError(resp.Body.Close())
		s.Equal(http.StatusForbidden, resp.StatusCode)
	}
}

// Use a real Streamable HTTP client with automatic MRTR disabled to observe
// the combined checkpoint and verify the API server sees no unconfirmed patch.
func (s *MRTRSuite) openAI() *mcp.ClientSession {
	s.start()
	ctx := s.T().Context()
	server := httptest.NewServer(s.mcpServer.StreamableHTTPHandler())
	s.T().Cleanup(server.Close)
	caps := &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}}
	caps.AddExtension("openai/elicitation", map[string]any{"form": map[string]any{}})
	client := mcp.NewClient(&mcp.Implementation{Name: "form-client", Version: "1"}, &mcp.ClientOptions{
		Capabilities: caps, MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
	})
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL + "/mcp"}, &mcp.ClientSessionOptions{ProtocolVersion: "2026-07-28"})
	s.Require().NoError(err)
	s.T().Cleanup(func() { s.NoError(session.Close()) })
	s.Require().Equal("2026-07-28", session.InitializeResult().ProtocolVersion)
	return session
}

func (s *MRTRSuite) TestOpenAIConfigMap() {
	ctx := s.T().Context()
	session := s.openAI()
	maps := kubernetes.NewForConfigOrDie(test.EnvTest().Config).CoreV1().ConfigMaps("default")
	const name = "mrtr-openai-test"
	call := &mcp.CallToolParams{Name: "resources_create_or_update", Arguments: map[string]any{"resource": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: " + name + "\n  namespace: default\ndata:\n  message: created\n  token: private-canary\n"}}
	{
		r, err := session.CallTool(ctx, call)
		s.Require().NoError(err)
		s.Require().True(r.NeedsInput(), "%+v", r)
		s.Require().Len(r.InputRequests, 1)
		s.Empty(r.Content)
		q := r.InputRequests["confirm"].(*mcp.ElicitParams)
		s.Contains(q.Message, "Apply resource?")
		s.True(strings.HasPrefix(q.Message, "Create ConfigMap default/"+name+"\n"))
		s.Contains(q.Message, "Patch ConfigMap?")
		s.Contains(q.Message, "PATCH /api/v1/namespaces/default/configmaps/"+name)
		s.Contains(q.Message, "Add data.message [redacted]")
		s.NotContains(q.Message, "created")
		s.NotContains(q.Message, "private-canary")
		s.Equal("form", q.Mode)
		data, err := json.Marshal(q.RequestedSchema)
		s.Require().NoError(err)
		s.JSONEq(`{"type":"object","properties":{}}`, string(data))
		s.Contains(q.Meta, "openai/elicitation")
		s.NotEmpty(r.RequestState)
		s.NotEqual(call.RequestState, r.RequestState)
		_, err = maps.Get(ctx, name, metav1.GetOptions{})
		s.Require().True(apierrors.IsNotFound(err))
		call.RequestState = r.RequestState
		call.InputResponses = mcp.InputResponseMap{"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"decision": "approve"}}}
	}
	r, err := session.CallTool(ctx, call)
	s.Require().NoError(err)
	s.Require().False(r.NeedsInput())
	s.Require().False(r.IsError, "%+v", r.Content)
	cm, err := maps.Get(ctx, name, metav1.GetOptions{})
	s.Require().NoError(err)
	defer func() { s.NoError(maps.Delete(ctx, name, metav1.DeleteOptions{})) }()
	s.Equal("created", cm.Data["message"])
	_, err = session.CallTool(ctx, call)
	s.Error(err, "consumed approval must fail")
}

func (s *MRTRSuite) TestLegacyAndStandardForm() {
	s.start()
	ctx := s.T().Context()
	server := httptest.NewServer(s.mcpServer.StreamableHTTPHandler())
	defer server.Close()
	for _, version := range []string{"2025-11-25", "2026-07-28"} {
		s.Run(version, func() {
			var prompts atomic.Int32
			client := mcp.NewClient(&mcp.Implementation{Name: "standard", Version: "1"}, &mcp.ClientOptions{
				ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					prompts.Add(1)
					return &mcp.ElicitResult{Action: "accept"}, nil
				},
			})
			session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL + "/mcp"}, &mcp.ClientSessionOptions{ProtocolVersion: version})
			s.Require().NoError(err)
			defer session.Close()
			s.Require().Equal(version, session.InitializeResult().ProtocolVersion)
			r, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "pods_list", Arguments: map[string]any{}})
			s.Require().NoError(err)
			s.False(r.IsError)
			s.Equal(int32(1), prompts.Load())
		})
	}
}

func (s *MRTRSuite) TestBatchDecisionsBeforeWrites() {
	ctx := s.T().Context()
	session := s.openAI()
	maps := kubernetes.NewForConfigOrDie(test.EnvTest().Config).CoreV1().ConfigMaps("default")
	names := []string{"mrtr-batch-first", "mrtr-batch-second"}
	var docs []string
	for _, name := range names {
		docs = append(docs, "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: "+name+"\n  namespace: default\ndata:\n  password: test-canary")
	}
	for _, decision := range []string{"decline", "accept"} {
		call := &mcp.CallToolParams{Name: "resources_create_or_update", Arguments: map[string]any{"resource": strings.Join(docs, "\n---\n")}}
		for i, name := range names {
			r, err := session.CallTool(ctx, call)
			s.Require().NoError(err)
			s.Require().True(r.NeedsInput(), "%+v", r.Content)
			q := r.InputRequests["confirm"].(*mcp.ElicitParams)
			s.Contains(q.Message, name)
			s.Contains(q.Message, "Apply resource?")
			s.Contains(q.Message, "Patch ConfigMap?")
			s.NotContains(q.Message, "test-canary")
			for _, target := range names {
				_, err = maps.Get(ctx, target, metav1.GetOptions{})
				s.Require().True(apierrors.IsNotFound(err))
			}
			call.RequestState = r.RequestState
			response := &mcp.ElicitResult{Action: "accept", Content: map[string]any{"decision": "approve"}}
			if i == 1 && decision == "decline" {
				response = &mcp.ElicitResult{Action: "decline"}
			}
			call.InputResponses = mcp.InputResponseMap{"confirm": response}
		}
		r, err := session.CallTool(ctx, call)
		s.Require().NoError(err)
		s.Require().False(r.NeedsInput())
		s.Require().Equal(decision == "decline", r.IsError, "%+v", r.Content)
		for _, name := range names {
			_, err := maps.Get(ctx, name, metav1.GetOptions{})
			if decision == "decline" {
				s.True(apierrors.IsNotFound(err))
			} else {
				s.Require().NoError(err)
				s.NoError(maps.Delete(ctx, name, metav1.DeleteOptions{}))
			}
		}
	}
}

func (s *MRTRSuite) TestIndependentPolicies() {
	ctx := s.T().Context()
	session := s.openAI()
	for _, tc := range []struct {
		tool          string
		args          map[string]any
		want, exclude string
	}{
		{"resources_create_or_update", map[string]any{"resource": "apiVersion: v1\nkind: Secret\nmetadata:\n  name: protected\n  namespace: default\nstringData:\n  private: never-print-me\n"}, "Secret contents", "Patch ConfigMap?"},
		{"resources_create_or_update", map[string]any{"resource": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: protected\n  namespace: default\ndata:\n  private: never-print-me\n"}, "Set data.private", "Read protected?"},
		{"resources_delete", map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "namespace": "default", "name": "example", "gracePeriodSeconds": int64(10)}, "Delete with 10 seconds grace", "Read protected?"},
		{"pods_run", map[string]any{"image": "never-print-me"}, "Patch Pod?", "Apply resource?"},
		{"resources_scale", map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "namespace": "default", "name": "example"}, "Scale?", "PATCH"},
	} {
		s.Run(tc.want, func() {
			call := &mcp.CallToolParams{Name: tc.tool, Arguments: tc.args}
			r, err := session.CallTool(ctx, call)
			s.Require().NoError(err)
			s.Require().True(r.NeedsInput(), "%+v", r.Content)
			q := r.InputRequests["confirm"].(*mcp.ElicitParams)
			s.Contains(q.Message, tc.want)
			s.NotContains(q.Message, tc.exclude)
			s.NotContains(q.Message, "never-print-me")
			call.RequestState = r.RequestState
			call.InputResponses = mcp.InputResponseMap{"confirm": &mcp.ElicitResult{Action: "decline"}}
			r, err = session.CallTool(ctx, call)
			s.Require().NoError(err)
			s.Require().False(r.NeedsInput())
			s.True(r.IsError)
		})
	}
}

func (s *MRTRSuite) TestUpdateComparison() {
	ctx := s.T().Context()
	session := s.openAI()
	maps := kubernetes.NewForConfigOrDie(test.EnvTest().Config).CoreV1().ConfigMaps("default")
	const name = "mrtr-comparison"
	created, err := maps.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Data:       map[string]string{"LOG_LEVEL": "info", "message": "old-canary", "same": "no-change"},
	}, metav1.CreateOptions{})
	s.Require().NoError(err)
	defer func() { s.NoError(maps.Delete(ctx, name, metav1.DeleteOptions{})) }()
	for _, changed := range []bool{true, false} {
		call := &mcp.CallToolParams{Name: "resources_create_or_update", Arguments: map[string]any{"resource": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: " + name + "\n  namespace: default\ndata:\n  LOG_LEVEL: debug\n  message: new-canary\n  same: no-change\n"}}
		r, err := session.CallTool(ctx, call)
		s.Require().NoError(err)
		s.Require().True(r.NeedsInput(), "%+v", r.Content)
		q := r.InputRequests["confirm"].(*mcp.ElicitParams)
		s.Contains(q.Message, "Change data.LOG_LEVEL info → debug")
		s.True(strings.HasPrefix(q.Message, "Update ConfigMap default/"+name+"\nChange data.LOG_LEVEL info → debug"))
		s.Contains(q.Message, "Change data.message [redacted]")
		s.NotContains(q.Message, "canary")
		s.NotContains(q.Message, "data.same")
		if changed {
			created.Data["message"] = "other-canary"
			_, err = maps.Update(ctx, created, metav1.UpdateOptions{})
			s.Require().NoError(err)
		}
		call.RequestState = r.RequestState
		call.InputResponses = mcp.InputResponseMap{"confirm": &mcp.ElicitResult{Action: "accept", Content: map[string]any{"decision": "approve"}}}
		r, err = session.CallTool(ctx, call)
		if changed {
			s.Error(err, "comparison changed while prompt was open")
		} else {
			s.Require().NoError(err)
			s.False(r.NeedsInput())
			s.False(r.IsError)
		}
		current, err := maps.Get(ctx, name, metav1.GetOptions{})
		s.Require().NoError(err)
		if changed {
			s.Equal("other-canary", current.Data["message"])
		} else {
			s.Equal("new-canary", current.Data["message"])
		}
	}
}
