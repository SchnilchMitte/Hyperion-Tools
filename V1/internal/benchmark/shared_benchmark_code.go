package benchmark

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

var versionedBenchmarkTopic = regexp.MustCompile(`^[a-zA-Z0-9_-]+(\.[a-zA-Z0-9_-]+)*$`)

// ValidTopic. Safety helper called by the benchmark commands before they can send anything.
// Takes a topic name and its permitted prefix. Returns whether the name stays within that benchmark namespace.
func ValidTopic(topic, prefix string) bool {
	suffix, ok := strings.CutPrefix(topic, prefix)
	return ok && len(topic) <= 249 && versionedBenchmarkTopic.MatchString(suffix)
}

// RunID. Benchmark setup helper.
// Takes no arguments and returns a random hexadecimal identifier for a run.
func RunID() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// ProducerOptions. Producer setup helper shared by the latency test and traffic generator.
// Takes acknowledgement and compression modes, batching delay, delivery deadline, and queue capacity. Returns Kafka options or an error.
func ProducerOptions(acks, compression string, linger, delivery time.Duration, buffer int) ([]kgo.Opt, error) {
	var ack kgo.Acks
	switch acks {
	case "all":
		ack = kgo.AllISRAcks()
	case "leader":
		ack = kgo.LeaderAck()
	default:
		return nil, fmt.Errorf("acks must be all or leader")
	}
	codecs := map[string]kgo.CompressionCodec{"none": kgo.NoCompression(), "gzip": kgo.GzipCompression(), "snappy": kgo.SnappyCompression(), "lz4": kgo.Lz4Compression(), "zstd": kgo.ZstdCompression()}
	codec, ok := codecs[compression]
	if !ok {
		return nil, fmt.Errorf("unsupported compression %q", compression)
	}
	if linger < 0 || delivery <= 0 || linger >= delivery || buffer < 1 || buffer > 100000 {
		return nil, fmt.Errorf("require 0 <= linger < delivery timeout and buffer in 1..100000")
	}
	opts := []kgo.Opt{kgo.RequiredAcks(ack), kgo.ProducerBatchCompression(codec), kgo.ProducerLinger(linger), kgo.RecordDeliveryTimeout(delivery), kgo.MaxBufferedRecords(buffer), kgo.MaxBufferedBytes(32 << 20)}
	if acks == "leader" {
		opts = append(opts, kgo.DisableIdempotentWrite())
	}
	return opts, nil
}

// EndOffsets pins every existing partition to its numeric log end before any sends.
// EndOffsets. Readiness helper used before benchmark sends. Reads current log positions without producing records.
// Takes cancellation, a Kafka client, and a topic. Returns numeric offsets indexed by topic and partition, or an error.
func EndOffsets(ctx context.Context, c *kgo.Client, topic string) (map[string]map[int32]kgo.Offset, error) {
	offsets, err := kadm.NewClient(c).ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	if err := offsets.Error(); err != nil {
		return nil, err
	}
	if len(offsets[topic]) == 0 {
		return nil, fmt.Errorf("%s has no readable partitions", topic)
	}
	for _, o := range offsets[topic] {
		if o.Offset < 0 {
			return nil, fmt.Errorf("%s partition %d has invalid end offset %d", topic, o.Partition, o.Offset)
		}
	}
	return offsets.KOffsets(), nil
}

// Match. Correlation helper used by the latency consumer.
// Takes a received record and the expected topic, run ID, and message ID. Returns whether all three match.
func Match(record *kgo.Record, topic, run, id string) bool {
	if record.Topic != topic || string(record.Key) != id {
		return false
	}
	for _, h := range record.Headers {
		if h.Key == "benchmark-run-id" {
			return string(h.Value) == run
		}
	}
	return false
}

type Stats struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

// Summarize. Reporting helper. Calculates nearest-rank percentiles for successful samples.
// Takes elapsed durations. Returns a statistics record in milliseconds, or nil for an empty sample.
func Summarize(samples []time.Duration) *Stats {
	if len(samples) == 0 {
		return nil
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	percentile := func(p float64) float64 {
		return float64(sorted[int(math.Ceil(p*float64(len(sorted))))-1]) / float64(time.Millisecond)
	}
	return &Stats{len(sorted), percentile(.50), percentile(.95), percentile(.99), percentile(1)}
}

// IsTimeout. Error-classification helper used when counting benchmark failures.
// Takes an error and returns whether it represents a context deadline, Kafka request timeout, or producer delivery timeout.
func IsTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kerr.RequestTimedOut) || errors.Is(err, kgo.ErrRecordTimeout)
}
