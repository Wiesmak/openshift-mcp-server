package kubernetes

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/containers/kubernetes-mcp-server/internal/mrtr"
)

// Compare only selected built-in objects using the same caller and client
// as the write. Never fetch Secrets or require an extra read permission.
// Unavailable, forbidden and confirmation-protected reads all fall back to
// displaying the submitted changes without a previous value.
func comparisonContext(ctx context.Context, client dynamic.ResourceInterface, gvr schema.GroupVersionResource, name string) context.Context {
	if !mrtr.RequiresConfirmation(ctx) || name == "" || gvr.Version != "v1" {
		return ctx
	}
	switch {
	case gvr.Group == "" && gvr.Resource == "configmaps":
	case gvr.Group == "apps" && (gvr.Resource == "deployments" || gvr.Resource == "statefulsets" || gvr.Resource == "replicasets"):
	default:
		return ctx
	}
	readCtx, cancel := context.WithTimeout(mrtr.PreviewRead(ctx), 3*time.Second)
	defer cancel()
	current, err := client.Get(readCtx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return mrtr.WithExisting(ctx, nil)
	}
	if err != nil {
		return ctx
	}
	return mrtr.WithExisting(ctx, current.Object)
}
