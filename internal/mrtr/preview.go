package mrtr

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"

	"github.com/containers/kubernetes-mcp-server/pkg/api"
)

type comparisonKey struct{}
type previewReadKey struct{}

// WithExisting supplies an optional, request-local comparison. A nil object
// means a confirmed 404. Never put this data in pending or in protocol logs.
func WithExisting(ctx context.Context, object map[string]any) context.Context {
	return context.WithValue(ctx, comparisonKey{}, object)
}

// PreviewRead makes a best-effort comparison subject to normal read policy.
// A protected GET must be skipped, never approved as part of a write.
func PreviewRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, previewReadKey{}, true)
}

func IsPreviewRead(ctx context.Context) bool {
	return ctx.Value(previewReadKey{}) == true
}

const hidden = "[redacted]"

// WithKubernetesOperation leads with the resolved target, even on clients
// which initially show only a few lines. Never use a body-supplied identity.
func WithKubernetesOperation(req *http.Request, resource *api.HTTPValidationRequest) context.Context {
	ctx := WithOperation(req, resource.Body)
	op, ok := ctx.Value(operationKey{}).(*operation)
	if !ok || resource.GVK == nil || !identifier.MatchString(resource.GVK.Kind) || !identifier.MatchString(resource.ResourceName) {
		return ctx
	}
	target := resource.ResourceName
	if resource.Namespace != "" {
		if !identifier.MatchString(resource.Namespace) {
			return ctx
		}
		target = resource.Namespace + "/" + target
	}
	var action string
	switch resource.Verb {
	case "delete":
		action = "Delete"
	case "update":
		action = "Update"
		if strings.HasSuffix(resource.Path, "/scale") {
			action = "Scale"
		}
	case "patch":
		action = "Patch"
		if strings.HasPrefix(op.ContentType, "application/apply-patch+") {
			action = "Apply"
			if old, known := ctx.Value(comparisonKey{}).(map[string]any); known {
				action = "Update"
				if old == nil {
					action = "Create"
				}
			}
		}
	default:
		return ctx
	}
	op.title = action + " " + resource.GVK.Kind + " " + target
	return ctx
}

// Only display known, typed fields from built-in Kubernetes endpoints.
// In particular, never infer safety from a user-supplied kind, print unknown
// strings, or fall back to dumping a body when decoding fails.
func preview(req *http.Request, body []byte) string {
	if req.Method == http.MethodGet || req.Method == http.MethodHead {
		return ""
	}
	var out strings.Builder
	line := func(s string) { out.WriteString("\n" + s) }
	if req.Method == http.MethodDelete {
		var opts struct {
			Grace *int64 `json:"gracePeriodSeconds"`
		}
		if json.Unmarshal(body, &opts) == nil && opts.Grace != nil {
			line(fmt.Sprintf("Delete with %d seconds grace", *opts.Grace))
		}
		if q := req.URL.Query(); q.Has("labelSelector") || q.Has("fieldSelector") {
			line("Selection filters " + hidden)
		}
		return out.String()
	}
	old, known := req.Context().Value(comparisonKey{}).(map[string]any)
	apply := strings.HasPrefix(req.Header.Get("Content-Type"), "application/apply-patch+")
	finish := func() string {
		if apply {
			mode := "Server-side apply"
			if req.URL.Query().Get("force") == "true" {
				mode += " · force ownership on conflict"
			}
			line(mode)
			if !known || old != nil {
				line("Apply may remove omitted fields.")
			}
		}
		return out.String()
	}
	var obj map[string]any
	if len(body) > 1<<20 || json.Unmarshal(body, &obj) != nil || obj == nil {
		line("Request body " + hidden)
		return finish()
	}
	path := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	// Match canonical namespaced API paths only. Unknown API groups,
	// paths, patch formats and custom resources get no value disclosure.
	core := len(path) == 6 && path[0] == "api" && path[1] == "v1" && path[2] == "namespaces"
	apps := len(path) >= 7 && path[0] == "apis" && path[1] == "apps" && path[2] == "v1" && path[3] == "namespaces"
	spec, _ := obj["spec"].(map[string]any)
	prev, _ := old["spec"].(map[string]any)
	switch {
	case core && path[4] == "secrets":
		line("Secret contents and metadata " + hidden)
		return finish()
	case core && path[4] == "configmaps":
		for _, section := range []string{"data", "binaryData"} {
			fields, _ := obj[section].(map[string]any)
			before, _ := old[section].(map[string]any)
			var keys []string
			for key, value := range fields {
				if existing, found := before[key]; found && reflect.DeepEqual(value, existing) {
					continue
				}
				keys = append(keys, key)
			}
			slices.Sort(keys)
			for i, key := range keys {
				if i >= 8 {
					line(fmt.Sprintf("… %d more %s keys", len(keys)-i, section))
					break
				}
				field := section + ".[key hidden]"
				if identifier.MatchString(key) {
					field = section + "." + key
				}
				action := "Set"
				if _, exists := before[key]; exists {
					action = "Change"
				} else if known {
					action = "Add"
				}
				if fields[key] == nil {
					action = "Remove"
				}
				detail := hidden
				if section == "data" {
					detail = configValue(key, before[key], fields[key])
				}
				line(action + " " + field + " " + detail)
			}
			if len(fields) > 0 && len(keys) == 0 {
				line("Submitted " + section + " keys unchanged")
			}
		}
	case apps && (len(path) == 7 || len(path) == 8 && path[7] == "scale") && (path[5] == "deployments" || path[5] == "statefulsets" || path[5] == "replicasets"):
		if replicas, ok := replicaCount(spec["replicas"]); ok {
			change := fmt.Sprintf("Set spec.replicas to %d", replicas)
			if was, ok := replicaCount(prev["replicas"]); ok {
				change = fmt.Sprintf("spec.replicas  %d → %d", was, replicas)
			}
			line(change)
		}
		template, _ := spec["template"].(map[string]any)
		pod, _ := template["spec"].(map[string]any)
		describeContainers(line, pod)
	case core && path[4] == "pods":
		describeContainers(line, spec)
	default:
		if len(spec) > 0 {
			line(fmt.Sprintf("Submitted spec fields (%d) %s", len(spec), hidden))
		}
	}
	if md, ok := obj["metadata"].(map[string]any); ok {
		for _, name := range []string{"labels", "annotations"} {
			if fields, ok := md[name].(map[string]any); ok && len(fields) > 0 {
				line(fmt.Sprintf("Submitted %s (%d) %s", name, len(fields), hidden))
			}
		}
	}
	if out.Len() == 0 {
		line("Requested values " + hidden)
	}
	return finish()
}

// A closed vocabulary is safer than trying to recognize arbitrary secrets
// in free text. Reject unknown keys and values, including earlier values.
func configValue(key string, old, next any) string {
	switch key {
	case "LOG_LEVEL", "log_level", "logLevel", "log-level":
	default:
		return hidden
	}
	level := func(v any) string {
		s, _ := v.(string)
		switch strings.ToLower(s) {
		case "trace", "debug", "info", "warn", "error", "fatal", "off":
			return s
		}
		return hidden
	}
	if old == nil {
		return level(next)
	}
	return level(old) + " → " + level(next)
}

func describeContainers(line func(string), spec map[string]any) {
	if containers, ok := spec["containers"].([]any); ok {
		line(fmt.Sprintf("Submitted containers (%d)", len(containers)))
		for i, item := range containers {
			if i >= 4 {
				line("Additional containers omitted")
				break
			}
			c, _ := item.(map[string]any)
			var fields []string
			for _, key := range []string{"image", "command", "args", "env", "envFrom", "resources", "volumeMounts", "ports", "securityContext"} {
				if _, ok := c[key]; ok {
					fields = append(fields, key)
				}
			}
			if len(fields) > 0 {
				line(fmt.Sprintf("containers[%d] %s %s", i, strings.Join(fields, ", "), hidden))
			}
			sc, _ := c["securityContext"].(map[string]any)
			if privileged, ok := sc["privileged"].(bool); ok {
				line(fmt.Sprintf("containers[%d].securityContext.privileged = %t", i, privileged))
			}
		}
	}
}

func replicaCount(value any) (int64, bool) {
	switch n := value.(type) {
	case int64:
		return n, n >= 0 && n <= 1<<31-1
	case float64:
		return int64(n), n >= 0 && n <= 1<<31-1 && float64(int64(n)) == n
	}
	return 0, false
}
