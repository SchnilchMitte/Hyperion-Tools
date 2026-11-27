package lib

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// TestOneMessageMatchesOnlyTheCurrentKey. Test entry point. Checks that stale or unrelated records are skipped until the correct control record arrives.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestOneMessageMatchesOnlyTheCurrentKey(t *testing.T) {
	key := []byte("this-run:1")
	reads := 0
	ack, observed, err := measure(t.Context(), key, func(_ context.Context, done func(error)) { done(nil) }, func(context.Context) ([]*kgo.Record, error) {
		reads++
		if reads == 1 {
			return []*kgo.Record{
				{Topic: ControlTopic, Key: []byte("old-run:1")},
				{Topic: ControlTopic, Key: []byte("this-run:2")},
				{Topic: FlowTopic, Key: key},
			}, nil
		}
		return []*kgo.Record{{Topic: ControlTopic, Key: key}}, nil
	})
	if err != nil || reads != 2 || ack < 0 || observed < ack {
		t.Fatalf("read calls=%d ack=%v observed=%v: %v", reads, ack, observed, err)
	}
}

// TestStaleRecordAloneTimesOut. Test entry point. Checks that an old record cannot make a new measurement pass and the deadline is reported.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestStaleRecordAloneTimesOut(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	key := []byte("current:1")
	reads := 0
	ack, observed, err := measure(ctx, key, func(_ context.Context, done func(error)) { done(nil) }, func(ctx context.Context) ([]*kgo.Record, error) {
		reads++
		if reads == 1 {
			return []*kgo.Record{{Topic: ControlTopic, Key: []byte("previous:1")}}, nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) || ack != 0 || observed != 0 {
		t.Fatalf("stale record: %s %s %v", ack, observed, err)
	}
}

// TestFailedSendCancelsReadEvenWithMatchingRecord. Test entry point. Checks that a send failure cancels the pending read and discards the sample.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestFailedSendCancelsReadEvenWithMatchingRecord(t *testing.T) {
	key := []byte("current:1")
	failed := errors.New("produce failed")
	ack, observed, err := measure(t.Context(), key, func(_ context.Context, done func(error)) { done(failed) }, func(ctx context.Context) ([]*kgo.Record, error) {
		if ctx.Err() == nil {
			t.Error("read was left pending after failed produce")
		}
		return []*kgo.Record{{Topic: ControlTopic, Key: key}}, nil
	})
	if !errors.Is(err, failed) || ack != 0 || observed != 0 {
		t.Fatalf("failed produce: %s %s %v", ack, observed, err)
	}
}

// TestPhaseStatisticsExcludeFailures. Test entry point. Checks that only successful samples contribute to latency statistics and that failures and timeouts are counted.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestPhaseStatisticsExcludeFailures(t *testing.T) {
	i := 0
	result, err := runPhase(t.Context(), 5, 0, func(context.Context) (time.Duration, time.Duration, error) {
		i++
		switch i {
		case 4:
			return 0, 0, context.DeadlineExceeded
		case 5:
			return 0, 0, fmt.Errorf("failed")
		}
		d := time.Duration(i) * time.Millisecond
		return d, d * 2, nil
	})
	if err == nil || result.Attempted != 5 || result.Success != 3 || result.Failed != 2 || result.TimedOut != 1 {
		t.Fatalf("phase %+v, %v", result, err)
	}
	if result.Ack.Min != 1 || result.Ack.Mean != 2 || result.Ack.P50 != 2 || result.Ack.P95 != 3 || result.Ack.P99 != 3 || result.Ack.Max != 3 || result.Consume.P95 != 6 {
		t.Fatalf("ack %+v consume %+v", result.Ack, result.Consume)
	}
	if stat := summarize(nil); stat != nil {
		t.Fatalf("empty sample returned %+v", stat)
	}
}

// TestTrafficRateAndBoundedDrain. Test entry point. Checks the pending-message limit, the drain deadline, and the throughput calculated from acknowledged records.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestTrafficRateAndBoundedDrain(t *testing.T) {
	var acked atomic.Int64
	ready := make(chan struct{})
	var pending []func(error)
	var maxPending int
	result, err := generate(t.Context(), 50*time.Millisecond, TrafficSettings{Rate: 10000, Size: 16}, 3, "run", &acked, ready, func(record *kgo.Record, callback func(error)) {
		if record.Topic != FlowTopic || len(record.Value) != 16 {
			t.Errorf("bad synthetic record: %+v", record)
		}
		pending = append(pending, callback)
		maxPending = max(maxPending, len(pending))
	}, func(ctx context.Context) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("flush is missing a deadline")
		}
		for _, done := range pending {
			done(nil)
		}
		return nil
	})
	if err != nil || maxPending != 3 || result.Attempted != 3 || result.Acked != 3 || result.AckedBytes != 48 || result.BytesPerSecond <= 0 ||
		result.RateAchieved >= float64(result.Rate) || result.RateAchieved != float64(result.Acked)/result.Elapsed {
		t.Fatalf("queue=%d result=%+v err=%v", maxPending, result, err)
	}
	select {
	case <-ready:
	default:
		t.Fatal("no readiness signal on acknowledgement")
	}
}

// TestTrafficCountsFailedAndUnconfirmedOnCancellation. Test entry point. Checks that cancellation preserves separate counts for rejected records and unconfirmed deliveries.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestTrafficCountsFailedAndUnconfirmedOnCancellation(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var acked atomic.Int64
	ready := make(chan struct{})
	n := 0
	result, err := generate(ctx, time.Second, TrafficSettings{Rate: 9000, Size: 64}, 8, "run", &acked, ready, func(_ *kgo.Record, done func(error)) {
		n++
		switch n {
		case 1:
			done(nil)
		case 2:
			done(errors.New("rejected"))
		case 3:
			stop()
		}
	}, func(context.Context) error { return context.DeadlineExceeded })
	if !errors.Is(err, context.DeadlineExceeded) || result.Attempted != 3 || result.Acked != 1 || result.Failed != 1 || result.Unconfirmed != 1 ||
		result.Reason != "stopped by caller" || result.FirstError != "rejected" {
		t.Fatalf("report %+v err=%v", result, err)
	}
}

// TestLoadedPhaseWaitsForAndJoinsSameGenerator. Test entry point. Checks that loaded measurement starts after readiness and waits for the generator to stop before returning.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestLoadedPhaseWaitsForAndJoinsSameGenerator(t *testing.T) {
	var acked atomic.Int64
	var joined atomic.Bool
	var began sync.Once
	entered := make(chan struct{})
	ready := make(chan struct{})
	s := TrafficSettings{Rate: 5000, Size: 32}
	phase, report, during, err := compareWithFlow(t.Context(), 100*time.Millisecond, ready, acked.Load,
		func(ctx context.Context, duration time.Duration) (TrafficResult, error) {
			defer joined.Store(true)
			return generate(ctx, duration, s, 16, "run", &acked, ready, func(_ *kgo.Record, done func(error)) { done(nil) }, func(context.Context) error {
				select {
				case <-entered:
				default:
					t.Error("generator stopped before control measurements")
				}
				return nil
			})
		}, func(context.Context) (time.Duration, time.Duration, error) {
			select {
			case <-ready:
			default:
				t.Error("control send before first flow ack")
			}
			began.Do(func() { close(entered) })
			return time.Millisecond, 2 * time.Millisecond, nil
		})
	if err != nil || !joined.Load() || phase == nil || phase.Success == 0 || report == nil || during <= 0 || report.Acked < during {
		t.Fatalf("phase=%+v flow=%+v acks during=%d joined=%t err=%v", phase, report, during, joined.Load(), err)
	}
}

// TestCanceledLoadStartupDoesNotLeaveGenerator. Test entry point. Checks that aborting startup stops the generator and prevents control measurements from starting.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestCanceledLoadStartupDoesNotLeaveGenerator(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	var joined atomic.Bool
	phase, _, _, err := compareWithFlow(ctx, time.Second, make(chan struct{}), func() int64 { return 0 },
		func(ctx context.Context, _ time.Duration) (TrafficResult, error) {
			stop()
			<-ctx.Done()
			joined.Store(true)
			return TrafficResult{}, ctx.Err()
		}, func(context.Context) (time.Duration, time.Duration, error) {
			t.Error("sent control records before flow readiness")
			return 0, 0, nil
		})
	if phase != nil || !errors.Is(err, context.Canceled) || !joined.Load() {
		t.Fatalf("phase=%+v joined=%t err=%v", phase, joined.Load(), err)
	}
}
