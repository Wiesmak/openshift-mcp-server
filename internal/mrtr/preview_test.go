package mrtr_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/containers/kubernetes-mcp-server/internal/mrtr"
	"github.com/containers/kubernetes-mcp-server/pkg/api"
)

func (s *RoundTripSuite) TestPreview() {
	const canary = "never-print-me"
	for _, tc := range []struct {
		name, path, body, want string
	}{
		{"configmap", "/api/v1/namespaces/ns/configmaps/demo", `{"data":{"message":"never-print-me","PASSWORD":"never-print-me"},"binaryData":{"cert":"never-print-me"},"metadata":{"annotations":{"token":"never-print-me"}}}`, "Change data.message [redacted]"},
		{"secret", "/api/v1/namespaces/ns/secrets/demo", `{"kind":"Deployment","data":{"never-print-me":"secret"},"stringData":{"key":"never-print-me"},"spec":{"replicas":984321}}`, "Secret contents"},
		{"known enum", "/api/v1/namespaces/ns/configmaps/demo", `{"data":{"LOG_LEVEL":"debug","logLevel":"never-print-me","api_key":"never-print-me"}}`, "data.LOG_LEVEL debug"},
		{"credential in log config", "/api/v1/namespaces/ns/configmaps/demo", `{"data":{"log_level":"debug never-print-me"}}`, "data.log_level [redacted]"},
		{"custom resource", "/apis/custom/v1/namespaces/ns/deployments/demo", `{"kind":"Deployment","spec":{"replicas":984321,"credentials":"never-print-me"}}`, "spec fields (2)"},
		{"workload", "/apis/apps/v1/namespaces/ns/deployments/demo", `{"spec":{"replicas":5,"template":{"spec":{"containers":[{"image":"never-print-me","env":[{"name":"PASSWORD","value":"never-print-me"}]}]}}}}`, "spec.replicas  2 → 5"},
		{"malformed replica", "/apis/apps/v1/namespaces/ns/statefulsets/demo", `{"spec":{"replicas":"never-print-me"}}`, "[redacted]"},
		{"malformed data", "/api/v1/namespaces/ns/configmaps/demo", `{"data":{"message":{"nested":"never-print-me"}}}`, "[redacted]"},
		{"malformed", "/api/v1/namespaces/ns/configmaps/demo", "never-print-me", "Request body [redacted]"},
		{"oversized", "/api/v1/namespaces/ns/configmaps/demo", strings.Repeat(canary, 100000), "Request body [redacted]"},
		{"json patch", "/api/v1/namespaces/ns/configmaps/demo", `[{"op":"replace","path":"/data/token","value":"never-print-me"}]`, "Request body [redacted]"},
	} {
		s.Run(tc.name, func() {
			s.SetupTest()
			s.handler = s.middleware()(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
				ctx = mrtr.WithExisting(ctx, map[string]any{"spec": map[string]any{"replicas": int64(2)}, "data": map[string]any{"message": "old-canary"}})
				r := httptest.NewRequestWithContext(ctx, http.MethodPatch, "https://cluster"+tc.path+"?key="+canary, nil)
				r.Header.Set("Content-Type", "application/apply-patch+yaml")
				_, err := mrtr.FromContext(ctx).Elicit(mrtr.WithOperation(r, []byte(tc.body)), s.prompt)
				return nil, err
			})
			q := s.ask()
			s.Contains(q.Message, tc.want)
			form, err := json.Marshal(q)
			s.Require().NoError(err)
			for _, value := range []string{canary, "old-canary", "984321"} {
				s.NotContains(string(form), value)
			}
		})
	}
}

func (s *RoundTripSuite) TestToolOnlyPreview() {
	s.req.Params.Name = "pods_exec"
	s.handler = s.middleware()(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		ctx = mrtr.WithTool(ctx, "pods_exec", map[string]any{"namespace": "default", "name": "target", "command": []string{"never-print-me"}})
		s.False(mrtr.DeferTool(ctx, "Run?"))
		_, err := mrtr.FromContext(ctx).Elicit(ctx, s.prompt)
		return nil, err
	})
	q := s.ask()
	s.Contains(q.Message, "name = target")
	s.NotContains(q.Message, "never-print-me")
}

func (s *RoundTripSuite) TestDeferredWriteGuard() {
	s.req.Params.Name = "resources_delete"
	s.handler = s.middleware()(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		ctx = mrtr.WithTool(ctx, "resources_delete", nil)
		s.Require().True(mrtr.DeferTool(ctx, "Delete?"))
		r := httptest.NewRequestWithContext(ctx, http.MethodDelete, "https://cluster/api/v1/namespaces/default/configmaps/demo", nil)
		s.Error(mrtr.BeforeWrite(r), "missing validator must fail closed")
		read := httptest.NewRequestWithContext(ctx, http.MethodGet, r.URL.String(), nil)
		_, matched := mrtr.DeferredTool(mrtr.WithOperation(read, nil))
		s.False(matched, "reads cannot satisfy a write")
		op := mrtr.WithOperation(r, nil)
		s.Error(mrtr.BeforeWrite(r.WithContext(op)), "missing approval must fail closed")
		return &mcp.CallToolResult{}, nil
	})
	_, err := s.call()
	s.NoError(err)
}

func (s *RoundTripSuite) TestHiddenChangeInvalidatesApproval() {
	for _, change := range []string{"payload", "query", "content type", "target"} {
		s.Run(change, func() {
			s.SetupTest()
			body, url, contentType := "one", "https://cluster/api/v1/namespaces/default/secrets/demo", "application/json"
			s.handler = s.middleware()(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
				r := httptest.NewRequestWithContext(ctx, http.MethodPatch, url, nil)
				r.Header.Set("Content-Type", contentType)
				op := mrtr.WithOperation(r, []byte(body))
				answer, err := mrtr.FromContext(ctx).Elicit(op, s.prompt)
				if err != nil {
					return nil, err
				}
				if answer.Action == api.ElicitActionAccept {
					s.writes.Add(1)
				}
				return &mcp.CallToolResult{}, nil
			})
			s.ask()
			switch change {
			case "payload":
				body = "two"
			case "query":
				url += "?fieldManager=other"
			case "content type":
				contentType = "application/merge-patch+json"
			case "target":
				url += "2"
			}
			_, err := s.call()
			s.Error(err)
			s.Zero(s.writes.Load())
		})
	}
}
