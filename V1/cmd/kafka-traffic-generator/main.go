package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"thesis/ndt-kafka/internal/benchmark"
	"thesis/ndt-kafka/internal/commandsetup"
)

const flowTopic = "bench.flow.v1"

// main. Entry point. Starts the traffic generator through the shared command runner.
// Takes no Go arguments. The runner reads terminal arguments and sets the process exit status.
func main() { commandsetup.Main(run) }

// run. Command handler. Paces synthetic sends, limits pending records, and attempts a bounded drain when sending stops.
// Takes cancellation and terminal arguments. Writes delivery and throughput totals as JSON and returns an error for an incomplete run.
func run(parent context.Context, args []string) error {
	f := flag.NewFlagSet("kafka-traffic-generator", flag.ContinueOnError)
	brokers := f.String("brokers", commandsetup.DefaultBroker, "comma-separated bootstrap brokers")
	topic := f.String("topic", flowTopic, "dedicated topic in the bench.flow.* namespace")
	rate := f.Int("rate", 1000, "target records/s (no catch-up bursts)")
	size := f.Int("payload-bytes", 512, "Kafka value size in bytes")
	duration := f.Duration("duration", time.Minute, "send window")
	delivery := f.Duration("request-timeout", 5*time.Second, "record delivery and startup timeout (minimum 1s)")
	flush := f.Duration("flush-timeout", 10*time.Second, "maximum drain time after sending stops")
	acks := f.String("acks", "all", "producer acknowledgements: all or leader")
	linger := f.Duration("linger", 5*time.Millisecond, "producer batching delay")
	compression := f.String("compression", "none", "none, gzip, snappy, lz4, or zstd")
	buffer := f.Int("buffer-records", 4096, "maximum buffered records; also capped at 32 MiB")
	runID := f.String("run-id", "", "run identifier (generated if omitted)")
	seed := f.Uint64("seed", 1, "seed for a reproducible synthetic payload set")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || !benchmark.ValidTopic(*topic, "bench.flow.") {
		return fmt.Errorf("load requires a bench.flow.* topic and accepts no positional arguments")
	}
	if *rate < 1 || *rate > 1000000 || *size < 1 || *size > 1<<20 || *duration <= 0 || *flush <= 0 || len(*runID) > 128 {
		return fmt.Errorf("invalid rate, payload size, duration, flush timeout or run ID")
	}
	if *runID == "" {
		*runID = benchmark.RunID()
	}
	opts, err := commandsetup.ClientOptions(*brokers, *delivery)
	if err != nil {
		return err
	}
	tuning, err := benchmark.ProducerOptions(*acks, *compression, *linger, *delivery, *buffer)
	if err != nil {
		return err
	}
	client, err := kgo.NewClient(append(opts, tuning...)...)
	if err != nil {
		return err
	}
	defer client.Close()
	startup, cancelStartup := context.WithTimeout(parent, *delivery)
	_, err = benchmark.EndOffsets(startup, client, *topic)
	cancelStartup()
	if err != nil {
		return fmt.Errorf("verify benchmark topic: %w", err)
	}

	// Reuse immutable seeded values, capped at 16 MiB even for the largest payload.
	rng := rand.New(rand.NewPCG(*seed, 0))
	var payloads [16][]byte
	for i := range payloads {
		payloads[i] = make([]byte, *size)
		for j := 0; j < *size; j += 8 {
			word := rng.Uint64()
			for k := 0; k < 8 && j+k < *size; k++ {
				payloads[i][j+k] = byte(word >> uint(8*k))
			}
		}
	}
	var mu sync.Mutex
	var acked, failed, timedOut int64
	var firstError string
	slots := make(chan struct{}, min(*buffer, (32<<20)/(*size+256)))
	var attempted int64
	period := time.Second / time.Duration(*rate)
	started := time.Now()
	ctx, cancel := context.WithTimeout(parent, *duration)
	defer cancel()
	next := started
	timer := time.NewTimer(0)
	defer timer.Stop()
loop:
	for ctx.Err() == nil {
		if wait := time.Until(next); wait > 0 {
			timer.Reset(wait)
			select {
			case <-ctx.Done():
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			break
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break loop
		}
		if ctx.Err() != nil {
			<-slots
			break
		}
		// Schedule from the actual attempt, so broker stalls do not create a burst.
		next = time.Now().Add(period)
		attempted++
		client.Produce(context.Background(), &kgo.Record{Topic: *topic, Key: strconv.AppendInt(nil, attempted, 10), Value: payloads[(attempted-1)%int64(len(payloads))], Headers: []kgo.RecordHeader{{Key: "benchmark-run-id", Value: []byte(*runID)}}}, func(_ *kgo.Record, err error) {
			mu.Lock()
			if err == nil {
				acked++
			} else {
				failed++
				if benchmark.IsTimeout(err) {
					timedOut++
				}
				if firstError == "" {
					firstError = err.Error()
				}
			}
			mu.Unlock()
			<-slots
		})
	}
	stopped := time.Now()
	drain, stopDrain := context.WithTimeout(context.Background(), *flush)
	drainErr := client.Flush(drain)
	stopDrain()
	finished := time.Now()
	mu.Lock()
	acknowledged, failures, timeouts, message := acked, failed, timedOut, firstError
	mu.Unlock()
	unconfirmed := attempted - acknowledged - failures
	elapsed := finished.Sub(started).Seconds()
	report := map[string]any{
		"kind": "synthetic Kafka load", "version": commandsetup.Version, "run_id": *runID, "seed": *seed,
		"started_utc": started.UTC(), "finished_utc": finished.UTC(), "brokers": *brokers, "topic": *topic,
		"target_records_per_second": *rate, "payload_bytes": *size, "acks": *acks, "linger": linger.String(), "compression": *compression,
		"buffer_records": *buffer, "duration": duration.String(), "request_timeout": delivery.String(), "flush_timeout": flush.String(),
		"send_window_seconds": stopped.Sub(started).Seconds(), "elapsed_seconds_including_drain": elapsed,
		"attempted": attempted, "acknowledged": acknowledged, "failed": failures, "timed_out_subset_of_failed": timeouts,
		"unconfirmed_at_flush_deadline": unconfirmed, "achieved_records_per_second": float64(acknowledged) / elapsed,
		"achieved_payload_mib_per_second": float64(acknowledged) * float64(*size) / (1 << 20) / elapsed,
		"interrupted":                     parent.Err() != nil,
	}
	if message != "" {
		report["first_error"] = message
	}
	if drainErr != nil {
		report["flush_error"] = drainErr.Error()
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	err = encoder.Encode(report)
	if failures+unconfirmed > 0 || attempted == 0 {
		err = errors.Join(err, fmt.Errorf("load had failed or unconfirmed deliveries, or no records were attempted"))
	}
	return errors.Join(err, drainErr)
}
