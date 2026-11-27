package lib

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	ControlBytes = 128
	ControlPause = 20 * time.Millisecond
)

type Latency struct {
	Min  float64 `json:"min_ms"`
	Mean float64 `json:"mean_ms"`
	P50  float64 `json:"p50_ms"`
	P95  float64 `json:"p95_ms"`
	P99  float64 `json:"p99_ms"`
	Max  float64 `json:"max_ms"`
}

// summarize. Statistics helper called after a measurement phase. Sorts successful durations in place to calculate nearest-rank percentiles.
// Takes a duration slice. Returns a latency summary in milliseconds or nil when there are no successful samples.
func summarize(samples []time.Duration) *Latency {
	if len(samples) == 0 {
		return nil
	}
	slices.Sort(samples)
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	n := len(samples)
	rank := func(percent float64) float64 { return ms(samples[int(math.Ceil(percent*float64(n)))-1]) }
	sum := 0.0
	for _, value := range samples {
		sum += ms(value)
	}
	return &Latency{Min: ms(samples[0]), Mean: sum / float64(n), P50: rank(.50), P95: rank(.95), P99: rank(.99), Max: ms(samples[n-1])}
}

type Phase struct {
	Started    time.Time `json:"started_utc"`
	Elapsed    float64   `json:"elapsed_seconds"`
	Attempted  int       `json:"attempted"`
	Success    int       `json:"successful"`
	Failed     int       `json:"failed_including_timeouts"`
	TimedOut   int       `json:"timeouts"`
	FirstError string    `json:"first_error,omitempty"`
	Ack        *Latency  `json:"ack,omitempty"`
	Consume    *Latency  `json:"send_to_consume,omitempty"`
}

type Comparison struct {
	ConsumeP50 float64 `json:"send_to_consume_p50_change_ms"`
	ConsumeP95 float64 `json:"send_to_consume_p95_change_ms"`
	ConsumeP99 float64 `json:"send_to_consume_p99_change_ms"`
	AckP50     float64 `json:"ack_p50_change_ms"`
	AckP95     float64 `json:"ack_p95_change_ms"`
	AckP99     float64 `json:"ack_p99_change_ms"`
}

type TestSettings struct {
	Messages int             `json:"messages,omitempty"`
	WithLoad bool            `json:"with_load"`
	Duration time.Duration   `json:"-"`
	Flow     TrafficSettings `json:"-"`
}

type TestResult struct {
	Version             string           `json:"version"`
	Brokers             string           `json:"brokers"`
	RunID               string           `json:"run_id"`
	Topic               string           `json:"topic"`
	Measurement         string           `json:"measurement"`
	PhaseLimit          string           `json:"phase_duration_limit,omitempty"`
	RequestLimit        string           `json:"sample_timeout"`
	ControlPayloadBytes int              `json:"control_payload_bytes"`
	ControlPause        string           `json:"control_pause"`
	Settings            TestSettings     `json:"settings"`
	RequestedFlow       *TrafficSettings `json:"requested_flow,omitempty"`
	Baseline            *Phase           `json:"baseline,omitempty"`
	Loaded              *Phase           `json:"loaded,omitempty"`
	Flow                *TrafficResult   `json:"synthetic_flow,omitempty"`
	DuringLoadAcks      int64            `json:"flow_acknowledgements_during_loaded_phase"`
	DuringLoadRate      float64          `json:"flow_acknowledged_records_per_second_during_loaded_phase,omitempty"`
	Difference          *Comparison      `json:"loaded_minus_baseline,omitempty"`
	Error               string           `json:"error,omitempty"`
}

type control struct {
	producer, consumer *kgo.Client
	sequence           int
	runID              string
	payload            []byte
}

// openControl. Setup helper for Test. Opens a producer and positions a consumer at the current numeric end offsets before sends begin.
// Takes cancellation, broker addresses, and a run ID. Returns both clients and the run's message state, or a startup error.
func openControl(ctx context.Context, address, id string) (*control, error) {
	producer, err := benchmarkProducer(address, 0, 8)
	if err != nil {
		return nil, err
	}
	offsets, err := startingOffsets(ctx, producer, ControlTopic)
	if err != nil {
		producer.Close()
		return nil, err
	}
	opts, err := BrokerOptions(address)
	if err != nil {
		producer.Close()
		return nil, err
	}
	consumer, err := kgo.NewClient(append(opts, kgo.ConsumePartitions(offsets), kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.FetchMaxWait(100*time.Millisecond))...)
	if err != nil {
		producer.Close()
		return nil, err
	}
	return &control{producer: producer, consumer: consumer, runID: id, payload: make([]byte, ControlBytes)}, nil
}

type ackResult struct {
	at  time.Time
	err error
}

// measure uses a unique key and accepts an observation only within the sample's
// deadline. The writer and fetch path run concurrently inside the Kafka clients.
// measure. Single-record helper called by control.next. Times acknowledgement and receipt of the same record.
// Takes cancellation, the expected record key, and functions for sending and reading. Returns acknowledgement time, consumption time, and any error.
func measure(ctx context.Context, key []byte, send func(context.Context, func(error)), read func(context.Context) ([]*kgo.Record, error)) (time.Duration, time.Duration, error) {
	sample, cancel := context.WithTimeout(ctx, RequestLimit)
	defer cancel()
	reading, stopReading := context.WithCancel(sample)
	defer stopReading()
	deadline, _ := sample.Deadline()
	ack := make(chan ackResult, 1)
	start := time.Now()
	send(sample, func(err error) {
		ack <- ackResult{at: time.Now(), err: err}
		if err != nil {
			stopReading()
		}
	})
	var consumed time.Time
	var fetchErr error
	for consumed.IsZero() {
		records, err := read(reading)
		now := time.Now()
		if err == nil && len(records) == 0 {
			err = reading.Err()
		}
		for _, record := range records {
			if record.Topic == ControlTopic && bytes.Equal(record.Key, key) {
				consumed = now
				break
			}
		}
		fetchErr = err
		if err != nil {
			break
		}
	}
	var confirmed ackResult
	select {
	case confirmed = <-ack:
	case <-sample.Done():
		select {
		case confirmed = <-ack:
		default:
			confirmed.err = sample.Err()
		}
	}
	if confirmed.err != nil {
		return 0, 0, fmt.Errorf("produce: %w", confirmed.err)
	}
	if !confirmed.at.IsZero() && confirmed.at.After(deadline) {
		return 0, 0, context.DeadlineExceeded
	}
	if consumed.IsZero() {
		return 0, 0, fmt.Errorf("consume matching record: %w", fetchErr)
	}
	if consumed.After(deadline) {
		return 0, 0, context.DeadlineExceeded
	}
	return confirmed.at.Sub(start), consumed.Sub(start), nil
}

// next. Callback that runPhase uses to measure the next control record.
// Takes cancellation, increments the run's message number, and calls measure with the Kafka clients. Returns both elapsed times or an error.
func (c *control) next(ctx context.Context) (time.Duration, time.Duration, error) {
	c.sequence++
	key := strconv.AppendInt(append([]byte(c.runID), ':'), int64(c.sequence), 10)
	return measure(ctx, key, func(ctx context.Context, done func(error)) {
		c.producer.TryProduce(ctx, &kgo.Record{Topic: ControlTopic, Key: key, Value: c.payload}, func(_ *kgo.Record, err error) { done(err) })
	}, func(ctx context.Context) ([]*kgo.Record, error) {
		fetches := c.consumer.PollRecords(ctx, 32)
		return fetches.Records(), fetches.Err()
	})
}

// runPhase. Phase helper shared by baseline and loaded measurements. Repeats control sends with pauses and records failed attempts separately.
// Takes cancellation, a message count or time window, and a function that measures one record. Returns phase totals and statistics, plus any failure.
func runPhase(ctx context.Context, messages int, duration time.Duration, next func(context.Context) (time.Duration, time.Duration, error)) (*Phase, error) {
	start := time.Now()
	end := start.Add(duration)
	result := &Phase{Started: start.UTC()}
	var acks, consumes []time.Duration
	for result.Attempted < messages || messages == 0 {
		if ctx.Err() != nil || duration > 0 && !time.Now().Before(end) {
			break
		}
		result.Attempted++
		ack, consume, err := next(ctx)
		if err != nil {
			result.Failed++
			if result.FirstError == "" {
				result.FirstError = err.Error()
			}
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kgo.ErrRecordTimeout) || errors.Is(err, kerr.RequestTimedOut) {
				result.TimedOut++
			}
		} else {
			result.Success++
			acks = append(acks, ack)
			consumes = append(consumes, consume)
		}
		if messages > 0 && result.Attempted >= messages {
			break
		}
		wait := ControlPause
		if duration > 0 {
			wait = min(wait, time.Until(end))
		}
		if wait <= 0 {
			break
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	result.Elapsed = time.Since(start).Seconds()
	result.Ack, result.Consume = summarize(acks), summarize(consumes)
	if result.Failed > 0 || result.Attempted == 0 || messages > 0 && result.Attempted != messages {
		return result, errors.Join(ctx.Err(), fmt.Errorf("control phase: %d successful, %d failed (%d timeouts), %d attempted: %s", result.Success, result.Failed, result.TimedOut, result.Attempted, result.FirstError))
	}
	return result, ctx.Err()
}

// Test. Latency benchmark entry point called by the test command.
// Takes cancellation, broker addresses, and test settings. Returns the baseline, optional loaded phase and traffic comparison, and any run error.
func Test(ctx context.Context, brokers string, s TestSettings) (result TestResult, err error) {
	result = TestResult{Version: "2.0.0", Brokers: brokers, RunID: rand.Text(), Topic: ControlTopic,
		Measurement: "application-level Kafka control send-to-consume and producer acknowledgement", Settings: s,
		ControlPayloadBytes: ControlBytes, ControlPause: ControlPause.String(), RequestLimit: RequestLimit.String()}
	defer func() {
		if err != nil {
			result.Error = err.Error()
		}
	}()
	if s.WithLoad {
		if s.Messages != 0 || s.Duration <= 0 || s.Duration > 5*time.Minute {
			return result, fmt.Errorf("combined test requires a duration up to 5m per phase and no fixed message count")
		}
		result.PhaseLimit = s.Duration.String()
		result.RequestedFlow = &s.Flow
	} else if s.Messages < 1 || s.Messages > 5000 {
		return result, fmt.Errorf("messages must be 1..5000")
	}
	ctx, cancel := context.WithTimeout(ctx, 11*time.Minute)
	defer cancel()
	c, err := openControl(ctx, brokers, result.RunID)
	if err != nil {
		return result, err
	}
	defer c.producer.Close()
	defer c.consumer.Close()
	var flow *Traffic
	if s.WithLoad {
		flow, err = OpenTraffic(ctx, brokers, s.Flow)
		if err != nil {
			return result, err
		}
		defer flow.Close()
	}
	baselineDuration := time.Duration(0)
	if s.WithLoad {
		baselineDuration = s.Duration
	}
	result.Baseline, err = runPhase(ctx, s.Messages, baselineDuration, c.next)
	if !s.WithLoad || result.Baseline.Success == 0 || ctx.Err() != nil {
		return result, err
	}
	baselineErr := err
	result.Loaded, result.Flow, result.DuringLoadAcks, err = compareWithFlow(ctx, s.Duration, flow.ready, flow.acked.Load, flow.Run, c.next)
	if result.Loaded != nil && result.Loaded.Elapsed > 0 {
		result.DuringLoadRate = float64(result.DuringLoadAcks) / result.Loaded.Elapsed
	}
	if result.Loaded != nil && result.Baseline.Consume != nil && result.Loaded.Consume != nil {
		a, b := result.Baseline, result.Loaded
		result.Difference = &Comparison{
			ConsumeP50: b.Consume.P50 - a.Consume.P50, ConsumeP95: b.Consume.P95 - a.Consume.P95, ConsumeP99: b.Consume.P99 - a.Consume.P99,
			AckP50: b.Ack.P50 - a.Ack.P50, AckP95: b.Ack.P95 - a.Ack.P95, AckP99: b.Ack.P99 - a.Ack.P99,
		}
	}
	return result, errors.Join(baselineErr, err)
}

// compareWithFlow. Coordination helper called by Test. Starts flow traffic, waits for its first acknowledgement, and stops and joins the generator after control measurements.
// Takes cancellation, a phase duration, a readiness signal, an acknowledgement counter, and functions to run traffic and measure control. Returns the loaded phase, traffic totals, overlapping acknowledgements, and any error.
func compareWithFlow(ctx context.Context, duration time.Duration, ready <-chan struct{}, acked func() int64,
	run func(context.Context, time.Duration) (TrafficResult, error), next func(context.Context) (time.Duration, time.Duration, error)) (*Phase, *TrafficResult, int64, error) {
	flowCtx, stop := context.WithCancel(ctx)
	defer stop()
	phaseCtx, endPhase := context.WithCancel(ctx)
	defer endPhase()
	type completion struct {
		result TrafficResult
		err    error
	}
	done := make(chan completion, 1)
	go func() {
		result, err := run(flowCtx, duration+2*RequestLimit+time.Second)
		done <- completion{result, err}
		if flowCtx.Err() == nil {
			endPhase()
		}
	}()
	startup, cancel := context.WithTimeout(ctx, RequestLimit)
	defer cancel()
	select {
	case <-ready:
	case result := <-done:
		return nil, &result.result, 0, errors.Join(fmt.Errorf("flow ended before readiness"), result.err)
	case <-startup.Done():
		stop()
		result := <-done
		return nil, &result.result, 0, errors.Join(fmt.Errorf("waiting for first flow acknowledgement: %w", startup.Err()), result.err)
	}
	before := acked()
	phase, phaseErr := runPhase(phaseCtx, 0, duration, next)
	during := acked() - before
	stop()
	result := <-done
	if during == 0 {
		phaseErr = errors.Join(phaseErr, fmt.Errorf("no synthetic flow acknowledgements during control measurements"))
	}
	return phase, &result.result, during, errors.Join(phaseErr, result.err)
}
