package mrtr

import (
	"context"
	"net/http"
	"regexp"
	"strings"

	"github.com/containers/kubernetes-mcp-server/pkg/api"
)

type toolKey struct{}

type toolInfo struct {
	method  string
	summary string
	// Set during the synchronous tool check, before entering the handler.
	// A non-nil pointer also covers rules with an empty message.
	deferred *string
}

// WithTool opts known Kubernetes handlers into combined confirmation. Never
// defer a tool with out-of-band effects (exec, Helm, external services), a
// read-only invocation, a legacy session or an unsupported form client.
func WithTool(ctx context.Context, name string, args map[string]any) context.Context {
	t := FromContext(ctx)
	if t == nil || name != t.name {
		return ctx
	}
	info := &toolInfo{summary: toolSummary(name, args)}
	if _, _, err := t.buildQuestion(&api.ElicitParams{}); err == nil {
		switch name {
		case "resources_create_or_update", "pods_run":
			info.method = http.MethodPatch
		case "resources_delete", "pods_delete":
			info.method = http.MethodDelete
		case "resources_scale":
			if _, ok := args["scale"]; ok {
				info.method = http.MethodPut
			}
		}
	}
	return context.WithValue(ctx, toolKey{}, info)
}

// DeferTool moves a matching rule to the write validator. No permission is
// granted here. BeforeWrite independently requires proof from that validator.
func DeferTool(ctx context.Context, message string) bool {
	info, _ := ctx.Value(toolKey{}).(*toolInfo)
	if info == nil || info.method == "" {
		return false
	}
	info.deferred = &message
	return true
}

func RequiresConfirmation(ctx context.Context) bool {
	info, _ := ctx.Value(toolKey{}).(*toolInfo)
	return info != nil && info.deferred != nil
}

// DeferredTool excludes discovery, reads and unrelated subrequests.
func DeferredTool(ctx context.Context) (string, bool) {
	info, _ := ctx.Value(toolKey{}).(*toolInfo)
	op, _ := ctx.Value(operationKey{}).(*operation)
	if info == nil || info.deferred == nil || op == nil || op.Method != info.method {
		return "", false
	}
	return *info.deferred, true
}

// MarkConfirmed records the decision only on this validation attempt. A
// subsequent request, even to the same URL, gets a fresh operation.
func MarkConfirmed(ctx context.Context) {
	if op, ok := ctx.Value(operationKey{}).(*operation); ok {
		op.confirmed = true
	}
}

var identifier = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$")

func toolSummary(name string, args map[string]any) string {
	var fields []string
	switch name {
	case "pods_exec":
		fields = []string{"namespace", "name", "container"}
	case "helm_list", "helm_install", "helm_uninstall", "pods_delete", "pods_run":
		fields = []string{"namespace", "name"}
	case "resources_scale", "resources_get", "resources_delete":
		fields = []string{"namespace", "kind", "name"}
	case "ossm_manage_istio_config", "kiali_manage_istio_config":
		fields = []string{"action", "meshCluster", "namespace", "group", "kind", "object"}
	default:
		return ""
	}
	var out strings.Builder
	for _, field := range fields {
		if value, ok := args[field].(string); ok && identifier.MatchString(value) {
			out.WriteString("\n" + field + " = " + value)
		}
	}
	switch name {
	case "pods_exec":
		out.WriteString("\nCommand and arguments [redacted]")
	case "helm_install":
		out.WriteString("\nChart reference and values [redacted]")
	case "ossm_manage_istio_config", "kiali_manage_istio_config":
		out.WriteString("\nConfiguration payload [redacted]")
	case "helm_list":
		if all, _ := args["all_namespaces"].(bool); all {
			out.WriteString("\nAll namespaces")
		}
	}
	return out.String()
}
