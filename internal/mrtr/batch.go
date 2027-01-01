package mrtr

import (
	"context"
	"errors"
)

type stepKey struct{}
type step struct {
	preflight bool
	validated *operation
	answers   int
}

// Stop locally at the transport, after all validators and before sending.
var errPlanned = errors.New("write validated for this batch")

// RunWrites is for sequential, deterministic Kubernetes operations only.
// Do not send an early write while a later operation still needs approval.
// First collect all decisions using the real validators, then run them again
// against the same ordered requests before allowing each dispatch. This is
// not an atomic Kubernetes transaction: an API failure can still interrupt it.
func RunWrites(ctx context.Context, count int, write func(context.Context, int) error) error {
	t := FromContext(ctx)
	info, _ := ctx.Value(toolKey{}).(*toolInfo)
	if count < 2 || t == nil || info == nil || info.method == "" {
		for i := range count {
			if err := write(ctx, i); err != nil {
				return err
			}
		}
		return nil
	}
	t.mu.Lock()
	start := t.index
	t.mu.Unlock()
	steps := make([]step, count)
	for i := range steps {
		steps[i].preflight = true
		err := write(context.WithValue(ctx, stepKey{}, &steps[i]), i)
		if err == nil {
			return errInvalid
		}
		if !errors.Is(err, errPlanned) {
			return err
		}
		if steps[i].validated == nil {
			return errInvalid
		}
	}
	t.mu.Lock()
	if t.question != nil || t.denied || t.failed != nil || t.wrote || t.index != len(t.answers) {
		t.mu.Unlock()
		return errInvalid
	}
	t.index = start
	t.mu.Unlock()
	for i := range steps {
		steps[i].preflight = false
		if err := write(context.WithValue(ctx, stepKey{}, &steps[i]), i); err != nil {
			return err
		}
	}
	return nil
}

// StableName keeps a server-generated pods_run target identical across rounds.
func StableName(ctx context.Context, candidate string) string {
	t := FromContext(ctx)
	if t == nil {
		return candidate
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.generatedName == "" {
		t.generatedName = candidate
	}
	return t.generatedName
}
