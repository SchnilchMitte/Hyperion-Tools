package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"thesis/ndt-kafka/internal/benchmark"
	"thesis/ndt-kafka/internal/commandsetup"
)

const controlTopic = "bench.control.v1"

type outcome struct {
	elapsed time.Duration
	err     error
	ignored int
}

type counts struct {
	Scheduled       int `json:"scheduled"`
	Attempted       int `json:"attempted"`
	Skipped         int `json:"skipped"`
	AckErrors       int `json:"ack_errors"`
	ConsumeErrors   int `json:"consume_errors"`
	AckTimeouts     int `json:"ack_timeouts"`
	ConsumeTimeouts int `json:"consume_timeouts"`
	Lost            int `json:"lost_or_unmatched_sends"`
	Ignored         int `json:"unrelated_records_ignored"`
}

// main. Entry point. Starts the latency-test executable through the shared command runner.
// Takes no Go arguments. The runner reads terminal arguments and sets the process exit status.
func main() { commandsetup.Main(run) }

// run. Command handler. Configures the clients, sends warm-up and measured records, and writes reports.
// Takes cancellation and terminal arguments. Prints the summary and report location, writes CSV and JSON, and returns any run or reporting error.
func run(parent context.Context, args []string) error {
	f := flag.NewFlagSet("kafka-latency-test", flag.ContinueOnError)
	brokers := f.String("brokers", commandsetup.DefaultBroker, "comma-separated bootstrap brokers")
	topic := f.String("topic", controlTopic, "dedicated topic in the bench.control.* namespace")
	count := f.Int("count", 100, "measured message count")
	warmup := f.Int("warmup", 10, "warm-up message count")
	size := f.Int("payload-bytes", 256, "Kafka value size")
	request := f.Duration("request-timeout", 5*time.Second, "deadline per message and startup request (minimum 1s)")
	overall := f.Duration("timeout", 5*time.Minute, "overall run deadline")
	linger := f.Duration("linger", 0, "producer batching delay")
	interval := f.Duration("interval", 100*time.Millisecond, "minimum pause between sequential messages")
	acks := f.String("acks", "all", "producer acknowledgements: all or leader")
	output := f.String("output-dir", "results", "parent for unique run output directory")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || !benchmark.ValidTopic(*topic, "bench.control.") {
		return fmt.Errorf("probe requires a bench.control.* topic and accepts no positional arguments")
	}
	if *count < 1 || *count > 1000000 || *warmup < 0 || *warmup > 1000000 || *size < 1 || *size > 1<<20 || *overall <= 0 || *interval < 0 {
		return fmt.Errorf("invalid count, warm-up, payload size, interval or timeout")
	}
	common, err := commandsetup.ClientOptions(*brokers, *request)
	if err != nil {
		return err
	}
	options, err := benchmark.ProducerOptions(*acks, "none", *linger, *request, 1)
	if err != nil {
		return err
	}
	producer, err := kgo.NewClient(append(append([]kgo.Opt{}, common...), options...)...)
	if err != nil {
		return err
	}
	defer producer.Close()

	started := time.Now()
	ctx, cancel := context.WithTimeout(parent, *overall)
	defer cancel()
	runID := benchmark.RunID()
	dir := filepath.Join(*output, "probe-"+runID)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	file, err := os.Create(filepath.Join(dir, "messages.csv"))
	if err != nil {
		return err
	}
	w := csv.NewWriter(file)
	writeErr := w.Write([]string{"run_id", "message_id", "phase", "send_started_utc", "ack_ms", "consumer_ms", "ack_error", "consumer_error", "unrelated_records", "status"})
	startup, cancelStartup := context.WithTimeout(ctx, *request)
	offsets, startErr := benchmark.EndOffsets(startup, producer, *topic)
	cancelStartup()
	var consumer *kgo.Client
	if startErr == nil {
		consumer, startErr = kgo.NewClient(append(common, kgo.ConsumePartitions(offsets), kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.FetchMaxWait(100*time.Millisecond))...)
	}
	if consumer != nil {
		defer consumer.Close()
	}

	measured := counts{Scheduled: *count}
	warming := counts{Scheduled: *warmup}
	var ackSamples, consumeSamples []time.Duration
	payload := make([]byte, *size)
	fillPayload(payload)
	for i := 0; i < *warmup+*count && writeErr == nil; i++ {
		id := strconv.Itoa(i + 1)
		phase := "measure"
		totals := &measured
		if i < *warmup {
			phase = "warmup"
			totals = &warming
		}
		row := []string{runID, id, phase, "", "", "", "", "", "0", "skipped"}
		if startErr != nil || ctx.Err() != nil {
			totals.Skipped++
			writeErr = w.Write(row)
			continue
		}
		totals.Attempted++
		sent := time.Now()
		ack, observed := measure(ctx, producer, consumer, *topic, runID, id, payload, *request, sent)
		row[3] = sent.UTC().Format(time.RFC3339Nano)
		row[4], row[6] = format(ack)
		row[5], row[7] = format(observed)
		row[8] = strconv.Itoa(observed.ignored)
		row[9] = "ok"
		totals.Ignored += observed.ignored
		if ack.err != nil {
			totals.AckErrors++
			if benchmark.IsTimeout(ack.err) {
				totals.AckTimeouts++
			}
		} else if totals == &measured {
			ackSamples = append(ackSamples, ack.elapsed)
		}
		if observed.err != nil {
			totals.ConsumeErrors++
			totals.Lost++
			if benchmark.IsTimeout(observed.err) {
				totals.ConsumeTimeouts++
			}
		} else if totals == &measured {
			consumeSamples = append(consumeSamples, observed.elapsed)
		}
		if ack.err != nil || observed.err != nil {
			row[9] = "failed"
		}
		writeErr = w.Write(row)
		if writeErr != nil || i+1 == *warmup+*count {
			break
		}
		timer := time.NewTimer(*interval)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	w.Flush()
	csvErr := errors.Join(writeErr, w.Error(), file.Close())
	// Preserve the scheduled denominator even if an output write failed.
	measured.Skipped = measured.Scheduled - measured.Attempted
	warming.Skipped = warming.Scheduled - warming.Attempted
	summary := map[string]any{
		"version": commandsetup.Version, "go_version": runtime.Version(), "kafka_client": clientVersion(), "run_id": runID,
		"mode": "sequential", "started_utc": started.UTC(), "finished_utc": time.Now().UTC(), "brokers": *brokers,
		"topic": *topic, "payload_bytes": *size, "acks": *acks, "linger": linger.String(), "interval": interval.String(),
		"timeout": overall.String(), "request_timeout": request.String(), "compression": "none", "idempotent": *acks == "all",
		"consumer": "direct numeric end offsets, no group or commits, 100ms fetch max wait",
		"measured": measured, "warmup": warming, "ack_latency": benchmark.Summarize(ackSamples), "consumer_latency": benchmark.Summarize(consumeSamples),
	}
	if startErr != nil {
		summary["startup_error"] = startErr.Error()
	}
	if ctx.Err() != nil {
		summary["context_error"] = ctx.Err().Error()
	}
	data, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return errors.Join(csvErr, err)
	}
	err = os.WriteFile(filepath.Join(dir, "summary.json"), append(data, '\n'), 0644)
	fmt.Printf("%s\nCSV and summary directory: %s\n", data, dir)
	if measured.Skipped+warming.Skipped+measured.AckErrors+measured.ConsumeErrors+warming.AckErrors+warming.ConsumeErrors > 0 {
		err = errors.Join(err, fmt.Errorf("probe did not complete all scheduled messages successfully"))
	}
	return errors.Join(csvErr, err, startErr, ctx.Err())
}

// measure. Measurement helper called once per record by run. Produces while the consumer looks for that record.
// Takes cancellation, both Kafka clients, the topic, run and record IDs, payload, timeout, and start time. Returns separate acknowledgement and consumption outcomes.
func measure(parent context.Context, producer, consumer *kgo.Client, topic, run, id string, payload []byte, timeout time.Duration, started time.Time) (outcome, outcome) {
	ctx, cancel := context.WithDeadline(parent, started.Add(timeout))
	defer cancel()
	deadline, _ := ctx.Deadline()
	ack := make(chan outcome, 1)
	observed := make(chan outcome, 1)
	go func() {
		ignored := 0
		for {
			fetches := consumer.PollRecords(ctx, 1)
			now := time.Now()
			for _, record := range fetches.Records() {
				if benchmark.Match(record, topic, run, id) {
					result := outcome{elapsed: now.Sub(started), ignored: ignored}
					if now.After(deadline) {
						result.err = context.DeadlineExceeded
					}
					observed <- result
					return
				}
				ignored++
			}
			if err := fetches.Err(); err != nil {
				observed <- outcome{err: err, ignored: ignored}
				return
			}
		}
	}()
	producer.Produce(ctx, &kgo.Record{Topic: topic, Key: []byte(id), Value: payload, Headers: []kgo.RecordHeader{{Key: "benchmark-run-id", Value: []byte(run)}}}, func(_ *kgo.Record, err error) {
		now := time.Now()
		if now.After(deadline) && err == nil {
			err = context.DeadlineExceeded
		}
		ack <- outcome{elapsed: now.Sub(started), err: err}
	})
	var result outcome
	select {
	case result = <-ack:
	case <-ctx.Done():
		select {
		case result = <-ack:
		default:
			result.err = ctx.Err()
		}
	}
	consumed := <-observed
	return result, consumed
}

// format. CSV helper used by run.
// Takes one measurement outcome. Returns elapsed milliseconds as text and a separate error string. Failed outcomes have an empty duration.
func format(o outcome) (string, string) {
	if o.err != nil {
		return "", o.err.Error()
	}
	return strconv.FormatFloat(float64(o.elapsed)/float64(time.Millisecond), 'f', 6, 64), ""
}

// fillPayload. Setup helper for run. Fills the provided byte slice with a repeating pattern.
// Takes the allocated payload buffer, changes it in place, and returns nothing.
func fillPayload(b []byte) {
	for i := range b {
		b[i] = byte(i % 251)
	}
}

// clientVersion. Reporting helper. Reads Go build metadata for the franz-go version.
// Takes no arguments and returns the dependency version or unknown.
func clientVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, mod := range info.Deps {
			if mod.Path == "github.com/twmb/franz-go" {
				return mod.Version
			}
		}
	}
	return "unknown"
}
