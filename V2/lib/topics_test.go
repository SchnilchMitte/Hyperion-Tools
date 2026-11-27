package lib

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
)

type fakeAdmin struct {
	states        map[string]*TopicState
	creates, sets int
	afterCreate   error
}

// Read. Test double for Kafka reads. Takes a context and topic name, and returns the topic state from the in-memory map or nil when absent.
func (f *fakeAdmin) Read(_ context.Context, name string) (*TopicState, error) {
	return f.states[name], nil
}

// Create. Test double for Kafka creation. Takes a context and topic definition, records the call, stores the resulting state, and returns the configured error.
func (f *fakeAdmin) Create(_ context.Context, t Topic) error {
	f.creates++
	replicas := map[int32]int{}
	for i := range t.Partitions {
		replicas[i] = int(t.Replicas)
	}
	f.states[t.Name] = &TopicState{Replicas: replicas, Settings: maps.Clone(t.Settings)}
	return f.afterCreate
}

// Set. Test double for Kafka config changes. Takes a context, topic name, and changed settings, and updates the in-memory values, returning nil.
func (f *fakeAdmin) Set(_ context.Context, name string, changes map[string]string) error {
	f.sets++
	maps.Copy(f.states[name].Settings, changes)
	return nil
}

// fixture. Test fixture helper. Takes no arguments and returns a small topic definition for the reconciliation tests.
func fixture() Topic {
	return Topic{Name: "net.example.v1", Partitions: 1, Replicas: 1, Settings: map[string]string{"cleanup.policy": "delete", "retention.ms": "100"}}
}

// TestCheckApplyAndIdempotence. Test entry point. Checks that check and unapproved apply write nothing and that applying the same approved plan twice creates only once.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestCheckApplyAndIdempotence(t *testing.T) {
	desired := []Topic{fixture()}
	f := &fakeAdmin{states: map[string]*TopicState{}, afterCreate: kerr.TopicAlreadyExists}
	var output bytes.Buffer
	if err := Reconcile(t.Context(), &output, f, desired, false, Approval{Yes: true}); err == nil || !strings.Contains(output.String(), "MISSING") || f.creates != 0 {
		t.Fatalf("read-only check result %v, writes %d, output %s", err, f.creates, &output)
	}
	if err := Reconcile(t.Context(), io.Discard, f, desired, true, Approval{}); err == nil || f.creates != 0 {
		t.Fatalf("applied without approval: %v", err)
	}
	approved := 0
	options := Approval{Confirm: func(context.Context) (bool, error) { approved++; return true, nil }}
	for range 2 {
		if err := Reconcile(t.Context(), io.Discard, f, desired, true, options); err != nil {
			t.Fatal(err)
		}
	}
	if f.creates != 1 || f.sets != 0 || approved != 1 {
		t.Fatalf("create %d set %d approved %d", f.creates, f.sets, approved)
	}
}

// TestDataImpactAndManualIntervention. Test entry point. Checks that data-impact changes require separate acceptance and that incompatible partition or replica settings block writes.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestDataImpactAndManualIntervention(t *testing.T) {
	topic := fixture()
	f := &fakeAdmin{states: map[string]*TopicState{topic.Name: {Replicas: map[int32]int{0: 1}, Settings: map[string]string{"cleanup.policy": "compact", "retention.ms": "-1", "unlisted.setting": "untouched"}}}}
	var out bytes.Buffer
	err := Reconcile(t.Context(), &out, f, []Topic{topic}, true, Approval{Yes: true})
	if err == nil || f.sets != 0 || !strings.Contains(out.String(), "DATA IMPACT") {
		t.Fatalf("dangerous apply: %v, %s", err, &out)
	}
	options := Approval{Yes: true, AcceptDataImpact: true}
	if err := Reconcile(t.Context(), io.Discard, f, []Topic{topic}, true, options); err != nil {
		t.Fatal(err)
	}
	if f.sets != 1 || f.states[topic.Name].Settings["unlisted.setting"] != "untouched" {
		t.Fatalf("settings %+v", f.states[topic.Name])
	}
	for _, partitionCount := range []int32{1, 2, 3} {
		f.states[topic.Name].Replicas = map[int32]int{0: 2, 1: 1}
		topic.Partitions = partitionCount
		if err := Reconcile(t.Context(), io.Discard, f, []Topic{topic}, true, options); err == nil || f.sets != 1 || f.creates != 0 {
			t.Fatalf("manual drift should prevent updates: %v", err)
		}
	}
}

// TestRefuseChangedPlanAndOutputFailure. Test entry point. Checks that apply refuses to write if the preview cannot be shown or live state changes after the preview.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestRefuseChangedPlanAndOutputFailure(t *testing.T) {
	topic := fixture()
	f := &fakeAdmin{states: map[string]*TopicState{topic.Name: {Replicas: map[int32]int{0: 1}, Settings: map[string]string{"cleanup.policy": "delete", "retention.ms": "50"}}}}
	options := Approval{Confirm: func(context.Context) (bool, error) {
		f.states[topic.Name].Settings["retention.ms"] = "500"
		return true, nil
	}}
	if err := Reconcile(t.Context(), io.Discard, f, []Topic{topic}, true, options); err == nil || !strings.Contains(err.Error(), "state changed") || f.sets != 0 {
		t.Fatalf("stale approval: %v", err)
	}
	err := Reconcile(t.Context(), brokenWriter{}, f, []Topic{topic}, true, Approval{Yes: true, AcceptDataImpact: true})
	if !errors.Is(err, io.ErrClosedPipe) || f.sets != 0 {
		t.Fatalf("could not show preview: %v", err)
	}
}

type brokenWriter struct{}

// Write. Test writer that simulates a closed output stream. Takes bytes, accepts none, and returns zero and an io.ErrClosedPipe error.
func (brokenWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

// TestPartialApplyFailureIsReported. Test entry point. Checks that apply reports a create error even if verification finds the topic afterward.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestPartialApplyFailureIsReported(t *testing.T) {
	f := &fakeAdmin{states: map[string]*TopicState{}, afterCreate: fmt.Errorf("create response lost")}
	if err := Reconcile(t.Context(), io.Discard, f, []Topic{fixture()}, true, Approval{Yes: true}); !errors.Is(err, f.afterCreate) {
		t.Fatalf("expected write error, got %v", err)
	}
}
