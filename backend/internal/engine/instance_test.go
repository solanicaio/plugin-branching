package engine

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestInstanceReady(t *testing.T) {
	cond := func(typ, status, reason, message string) any {
		return map[string]any{"type": typ, "status": status, "reason": reason, "message": message}
	}
	tests := map[string]struct {
		generation, observed int64
		conditions           []any
		failed               bool
		pending              string
	}{
		"ready": {conditions: []any{cond("Ready", "True", "Ready", "The instance is ready")}},
		"no status yet": {
			generation: 1,
			pending:    "instance b is pending",
		},
		"status of an older spec": {
			generation: 2, observed: 1,
			conditions: []any{cond("Ready", "True", "Ready", ""), cond("Unattended", "Unknown", "NotResponding", "the provider hasn't reported")},
			pending:    "unattended: the provider hasn't reported",
		},
		"creating": {
			generation: 1, observed: 1,
			conditions: []any{cond("Ready", "False", "Creating", "The database is being created"), cond("Stalled", "False", "Reconciling", "")},
			pending:    "The database is being created (Creating)",
		},
		"stalled": {
			generation: 1, observed: 1,
			conditions: []any{cond("Ready", "False", "ValidationFailed", "bad snapshot"), cond("Stalled", "True", "ValidationFailed", "bad snapshot")},
			failed:     true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			inst := &unstructured.Unstructured{Object: map[string]any{
				"status": map[string]any{"observedGeneration": tt.observed, "conditions": tt.conditions},
			}}
			inst.SetName("b")
			inst.SetGeneration(tt.generation)
			err := InstanceReady(inst)
			p, pending := IsPending(err)
			f, failed := IsFailed(err)
			switch {
			case tt.failed:
				if !failed || f.Reason != ReasonInstanceStalled {
					t.Fatalf("want failed, got %v", err)
				}
			case tt.pending != "":
				if !pending || !strings.Contains(p.Message, tt.pending) {
					t.Fatalf("want pending %q, got %v", tt.pending, err)
				}
			case err != nil:
				t.Fatalf("want ready, got %v", err)
			}
		})
	}
}
