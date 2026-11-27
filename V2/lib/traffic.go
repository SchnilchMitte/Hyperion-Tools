package lib

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type TrafficSettings struct {
	Rate int `json:"requested_records_per_second"`
	Size int `json:"payload_bytes"`
}

// Validate. Settings helper used before traffic starts. Checks rate and payload size against supported bounds.
// Takes the receiver's traffic settings and returns an error for invalid values, otherwise nil.
func (s TrafficSettings) Validate() error {
	if s.Rate < 1 || s.Rate > 100000 || s.Size < 1 || s.Size > 512<<10 {
		return fmt.Errorf("require rate 1..100000 records/s and size 1..524288 bytes")
	}
	return nil
}

type TrafficResult struct {
	TrafficSettings
	Topic          string    `json:"topic"`
	RunID          string    `json:"run_id"`
	Reason         string    `json:"stop_reason"`
	Started        time.Time `json:"started_utc"`
	Elapsed        float64   `json:"elapsed_seconds_including_drain"`
	SendSeconds    float64   `json:"send_seconds"`
	Attempted      int64     `json:"attempted"`
	Acked          int64     `json:"acknowledged"`
	Failed         int64     `json:"failed"`
	Unconfirmed    int64     `json:"unconfirmed"`
	SubmittedBytes int64     `json:"attempted_payload_bytes"`
	AckedBytes     int64     `json:"acknowledged_payload_bytes"`
	RateAchieved   float64   `json:"achieved_records_per_second"`
	BytesPerSecond float64   `json:"acknowledged_payload_bytes_per_second"`
	FirstError     string    `json:"first_error,omitempty"`
}

type Traffic struct {
	settings TrafficSettings
	producer *kgo.Client
	capacity int
	runID    string
	acked    atomic.Int64
	ready    chan struct{}
}

// OpenTraffic validates topic availability without publishing any records.
// OpenTraffic. Traffic setup entry point shared by the standalone command and combined test.
// Takes cancellation, broker addresses, and traffic settings. Returns a generator ready to use or an error. It checks topic availability before any send.
func OpenTraffic(ctx context.Context, brokers string, s TrafficSettings) (*Traffic, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	capacity := min(4096, (16<<20)/(s.Size+256))
	producer, err := benchmarkProducer(brokers, 3*time.Millisecond, capacity)
	if err != nil {
		return nil, err
	}
	if _, err := startingOffsets(ctx, producer, FlowTopic); err != nil {
		producer.Close()
		return nil, err
	}
	return &Traffic{settings: s, producer: producer, capacity: capacity, runID: rand.Text(), ready: make(chan struct{})}, nil
}

// Close. Cleanup method called after the generator stops. Closes the Kafka producer owned by the receiver. Takes no arguments and returns nothing.
func (t *Traffic) Close() { t.producer.Close() }

// Run sends until duration expires or ctx is canceled. Call it once per Traffic.
// Run. Traffic generation entry point shared by the standalone command and combined test. Call it once per opened generator.
// Takes cancellation and a send duration. Runs the paced generator, attempts to drain pending records, and returns delivery totals and any error.
func (t *Traffic) Run(ctx context.Context, duration time.Duration) (TrafficResult, error) {
	return generate(ctx, duration, t.settings, t.capacity, t.runID, &t.acked, t.ready,
		func(record *kgo.Record, done func(error)) {
			t.producer.TryProduce(context.Background(), record, func(_ *kgo.Record, err error) { done(err) })
		}, t.producer.Flush)
}

// generate. Traffic loop helper called by Run. Paces sends, limits pending work, and signals readiness on the first acknowledgement.
// Takes cancellation, duration, settings, queue capacity, run ID, acknowledgement state, and submit and flush functions. Returns delivery counts, elapsed time, achieved throughput, and any error.
func generate(ctx context.Context, duration time.Duration, s TrafficSettings, capacity int, runID string, acked *atomic.Int64, ready chan struct{},
	submit func(*kgo.Record, func(error)), flush func(context.Context) error) (TrafficResult, error) {
	var mu sync.Mutex
	var failed int64
	var firstError string
	payload := make([]byte, s.Size)
	rand.Read(payload)
	slots := make(chan struct{}, capacity)
	started := time.Now()
	result := TrafficResult{TrafficSettings: s, Topic: FlowTopic, RunID: runID, Started: started.UTC()}
	window, cancel := context.WithTimeout(ctx, duration)
	defer cancel()
	// A 1 ms pacing tick batches sends at higher rates. Missed ticks and
	// backpressure never build up credit for a catch-up burst.
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	credit := 0
sendLoop:
	for {
		select {
		case <-window.Done():
			break sendLoop
		case <-ticker.C:
		}
		credit += s.Rate
		count := credit / 1000
		credit %= 1000
	batch:
		for range count {
			if window.Err() != nil {
				break sendLoop
			}
			select {
			case slots <- struct{}{}:
			default:
				break batch
			}
			result.Attempted++
			key := strconv.AppendInt(append([]byte(runID), ':'), result.Attempted, 10)
			record := &kgo.Record{Topic: FlowTopic, Key: key, Value: payload}
			submit(record, func(err error) {
				mu.Lock()
				if err != nil {
					failed++
					if firstError == "" {
						firstError = err.Error()
					}
				} else if acked.Add(1) == 1 {
					close(ready)
				}
				mu.Unlock()
				<-slots
			})
		}
	}
	ticker.Stop()
	result.SendSeconds = time.Since(started).Seconds()
	result.Reason = "duration elapsed"
	if ctx.Err() != nil {
		result.Reason = "stopped by caller"
	}
	drain, cancelDrain := context.WithTimeout(context.Background(), RequestLimit)
	err := flush(drain)
	cancelDrain()
	result.Elapsed = time.Since(started).Seconds()
	mu.Lock()
	result.Acked, result.Failed, result.FirstError = acked.Load(), failed, firstError
	mu.Unlock()
	result.Unconfirmed = result.Attempted - result.Acked - result.Failed
	result.SubmittedBytes = result.Attempted * int64(s.Size)
	result.AckedBytes = result.Acked * int64(s.Size)
	result.RateAchieved = float64(result.Acked) / result.Elapsed
	result.BytesPerSecond = float64(result.AckedBytes) / result.Elapsed
	if result.Acked == 0 || result.Failed+result.Unconfirmed > 0 {
		err = errors.Join(err, fmt.Errorf("flow traffic incomplete: %d acknowledged, %d failed, %d unconfirmed", result.Acked, result.Failed, result.Unconfirmed))
	}
	return result, err
}
