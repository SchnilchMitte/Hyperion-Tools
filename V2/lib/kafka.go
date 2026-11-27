package lib

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	DefaultBroker = "172.20.202.41:9092"
	ControlTopic  = "bench.control.v1"
	FlowTopic     = "bench.flow.v1"
	RequestLimit  = 4 * time.Second
)

// BrokerOptions. Shared Kafka connection setup helper.
// Takes a comma-separated list of host:port addresses. Returns validated client options with connection and retry limits, or an error.
func BrokerOptions(address string) ([]kgo.Opt, error) {
	seeds := strings.Split(address, ",")
	for i, s := range seeds {
		seeds[i] = strings.TrimSpace(s)
		host, port, err := net.SplitHostPort(seeds[i])
		number, numErr := strconv.Atoi(port)
		if err != nil || numErr != nil || host == "" || number < 1 || number > 65535 {
			return nil, fmt.Errorf("invalid broker %q; use host:port", s)
		}
	}
	// franz-go disables metadata-based automatic topic creation by default.
	return []kgo.Opt{kgo.SeedBrokers(seeds...), kgo.DialTimeout(2 * time.Second), kgo.RetryTimeout(RequestLimit), kgo.RequestTimeoutOverhead(RequestLimit)}, nil
}

// benchmarkProducer. Producer setup helper shared by the control test and traffic generator.
// Takes broker addresses, batch wait time, and pending-record capacity. Returns a Kafka producer or a setup error.
func benchmarkProducer(address string, linger time.Duration, capacity int) (*kgo.Client, error) {
	opts, err := BrokerOptions(address)
	if err != nil {
		return nil, err
	}
	return kgo.NewClient(append(opts, kgo.RequiredAcks(kgo.AllISRAcks()), kgo.ProducerLinger(linger), kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.RecordDeliveryTimeout(RequestLimit), kgo.MaxBufferedRecords(capacity), kgo.MaxBufferedBytes(16<<20))...)
}

// startingOffsets. Startup helper that verifies the benchmark topic is readable and captures its current end offsets.
// Takes cancellation, a Kafka client, and the topic name. Returns numeric offsets by topic and partition or a broker or metadata error.
func startingOffsets(parent context.Context, client *kgo.Client, topic string) (map[string]map[int32]kgo.Offset, error) {
	ctx, cancel := context.WithTimeout(parent, RequestLimit)
	defer cancel()
	offsets, err := kadm.NewClient(client).ListEndOffsets(ctx, topic)
	if err == nil {
		err = offsets.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("%s: cannot read end offsets (check broker access and benchmark topics): %w", topic, err)
	}
	if len(offsets[topic]) == 0 {
		return nil, fmt.Errorf("%s has no visible partitions; check benchmark topics", topic)
	}
	for partition, o := range offsets[topic] {
		if o.Offset < 0 {
			return nil, fmt.Errorf("%s partition %d returned invalid end offset %d", topic, partition, o.Offset)
		}
	}
	return offsets.KOffsets(), nil
}
