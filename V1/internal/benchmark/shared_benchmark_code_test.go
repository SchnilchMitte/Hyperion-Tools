package benchmark

import (
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// TestBenchmarkTopicBoundary. Test entry point. Checks that the benchmark accepts a permitted test topic and rejects production or malformed topic names.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestBenchmarkTopicBoundary(t *testing.T) {
	for _, name := range []string{"bench.control.v1", "bench.control.local.v2"} {
		if !ValidTopic(name, "bench.control.") {
			t.Errorf("rejected %q", name)
		}
	}
	for _, name := range []string{"bench.flow.v1", "net.control.command.v1", "bench.control.", "bench.control..v1", "bench.control./v1"} {
		if ValidTopic(name, "bench.control.") {
			t.Errorf("accepted %q", name)
		}
	}
}

// TestMatch. Test entry point. Checks that topic name, run ID, and message ID must all match for a received record to qualify.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestMatch(t *testing.T) {
	record := &kgo.Record{Topic: "bench.control.v1", Key: []byte("42"), Headers: []kgo.RecordHeader{{Key: "benchmark-run-id", Value: []byte("current")}}}
	for _, tc := range []struct {
		topic, run, id string
		want           bool
	}{
		{"bench.control.v1", "current", "42", true},
		{"bench.control.v1", "old", "42", false},
		{"bench.control.v1", "current", "41", false},
		{"bench.flow.v1", "current", "42", false},
	} {
		if got := Match(record, tc.topic, tc.run, tc.id); got != tc.want {
			t.Errorf("%+v: got %v", tc, got)
		}
	}
	record.Headers = nil
	if Match(record, record.Topic, "current", "42") {
		t.Fatal("accepted missing run ID")
	}
}

// TestNearestRank. Test entry point. Checks nearest-rank percentiles, one-value and empty samples, and preservation of the caller's slice.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestNearestRank(t *testing.T) {
	samples := make([]time.Duration, 100)
	for i := range samples {
		samples[i] = time.Duration(100-i) * time.Millisecond
	}
	for _, tc := range []struct {
		input []time.Duration
		want  *Stats
	}{
		{nil, nil},
		{[]time.Duration{500 * time.Microsecond}, &Stats{1, .5, .5, .5, .5}},
		{samples, &Stats{100, 50, 95, 99, 100}},
	} {
		got := Summarize(tc.input)
		if fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("got %+v, want %+v", got, tc.want)
		}
	}
	if samples[0] != 100*time.Millisecond {
		t.Fatal("modified input order")
	}
}
