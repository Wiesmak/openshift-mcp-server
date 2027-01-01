package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/suite"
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
// both checkpoints and verify the API server sees no unconfirmed patch.
func (s *MRTRSuite) TestOpenAIConfigMap() {
	s.start()
	ctx := s.T().Context()
	server := httptest.NewServer(s.mcpServer.StreamableHTTPHandler())
	defer server.Close()
	caps := &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}}}
	caps.AddExtension("openai/elicitation", map[string]any{"form": map[string]any{}})
	client := mcp.NewClient(&mcp.Implementation{Name: "form-client", Version: "1"}, &mcp.ClientOptions{
		Capabilities: caps, MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
	})
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL + "/mcp"}, &mcp.ClientSessionOptions{ProtocolVersion: "2026-07-28"})
	s.Require().NoError(err)
	defer session.Close()
	s.Require().Equal("2026-07-28", session.InitializeResult().ProtocolVersion)
	maps := kubernetes.NewForConfigOrDie(test.EnvTest().Config).CoreV1().ConfigMaps("default")
	const name = "mrtr-openai-test"
	call := &mcp.CallToolParams{Name: "resources_create_or_update", Arguments: map[string]any{"resource": "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: " + name + "\n  namespace: default\ndata:\n  message: created\n"}}
	for _, message := range []string{"Apply resource?", "Patch ConfigMap?"} {
		r, err := session.CallTool(ctx, call)
		s.Require().NoError(err)
		s.Require().True(r.NeedsInput(), "%+v", r)
		s.Require().Len(r.InputRequests, 1)
		s.Empty(r.Content)
		q := r.InputRequests["confirm"].(*mcp.ElicitParams)
		s.Contains(q.Message, message)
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
