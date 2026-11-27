package topicadmin

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"thesis/ndt-kafka/internal/topicconfig"
)

type fakeAdmin struct {
	existing  map[string]*Actual
	calls     []string
	createErr error
}

// Inspect. Test double for the admin read operation.
// Takes a context and topic name. Returns the in-memory state or nil if absent, with no broker lookup.
func (f *fakeAdmin) Inspect(_ context.Context, name string) (*Actual, error) {
	return f.existing[name], nil
}

// Create. Test double for the admin write operation.
// Takes a context and topic definition. Records the create call, stores fake state, and returns the configured test error.
func (f *fakeAdmin) Create(_ context.Context, t topicconfig.Topic) error {
	f.calls = append(f.calls, t.Name)
	actual := &Actual{Replicas: map[int32]int{}, Configs: map[string]Config{}}
	for i := int32(0); i < t.Partitions; i++ {
		actual.Replicas[i] = int(t.Replication)
	}
	for key, value := range t.Configs {
		actual.Configs[key] = Config{&value, kmsg.ConfigSourceDynamicTopicConfig}
	}
	f.existing[t.Name] = actual
	return f.createErr
}

// desired. Test fixture helper. Takes no arguments and returns a small topic configuration for the admin tests.
func desired() topicconfig.TopicConfig {
	return topicconfig.TopicConfig{Version: 1, Topics: []topicconfig.Topic{{Name: "net.test.v1", Partitions: 2, Replication: 1, Configs: map[string]string{"cleanup.policy": "delete"}}}}
}

// TestApplyIdempotentAndRace. Test entry point. Checks that repeated apply requests do not create a topic twice and that an already-exists response is verified.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestApplyIdempotentAndRace(t *testing.T) {
	for _, createErr := range []error{nil, kerr.TopicAlreadyExists} {
		f := &fakeAdmin{existing: map[string]*Actual{}, createErr: createErr}
		var out bytes.Buffer
		if err := Run(t.Context(), &out, f, desired(), false); err == nil || len(f.calls) != 0 || !strings.Contains(out.String(), "MISSING") {
			t.Fatalf("check: %v, %s", err, &out)
		}
		for range 2 {
			out.Reset()
			if err := Run(t.Context(), &out, f, desired(), true); err != nil || !strings.Contains(out.String(), "CORRECT") {
				t.Fatalf("apply: %v, %s", err, &out)
			}
		}
		if len(f.calls) != 1 {
			t.Fatalf("create calls: %v", f.calls)
		}
	}
}

// TestDriftAndInheritedDefaults. Test entry point. Checks how the report treats matching inherited values, unrelated settings, and differences in declared settings or replicas.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestDriftAndInheritedDefaults(t *testing.T) {
	policy, irrelevant := "delete", "-1"
	actual := &Actual{Replicas: map[int32]int{0: 1, 1: 1}, Configs: map[string]Config{
		"cleanup.policy":  {&policy, kmsg.ConfigSourceDefaultConfig},
		"retention.bytes": {&irrelevant, kmsg.ConfigSourceDefaultConfig},
	}}
	f := &fakeAdmin{existing: map[string]*Actual{"net.test.v1": actual}}
	var out bytes.Buffer
	if err := Run(t.Context(), &out, f, desired(), false); err != nil || !strings.Contains(out.String(), "inherited") || strings.Contains(out.String(), "retention.bytes") {
		t.Fatalf("check: %v, %s", err, &out)
	}
	policy = "compact"
	actual.Replicas[1] = 2
	out.Reset()
	if err := Run(t.Context(), &out, f, desired(), true); err == nil || !strings.Contains(out.String(), "DRIFTED") || !strings.Contains(out.String(), "partition 1 replication_factor=2") || len(f.calls) != 0 {
		t.Fatalf("apply: %v, %s", err, &out)
	}
}

// TestPartialCreateError. Test entry point. Checks that a write error survives verification even if the topic subsequently appears.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestPartialCreateError(t *testing.T) {
	f := &fakeAdmin{existing: map[string]*Actual{}, createErr: errors.New("create response lost")}
	if err := Run(t.Context(), &bytes.Buffer{}, f, desired(), true); !errors.Is(err, f.createErr) {
		t.Fatalf("got %v", err)
	}
}
