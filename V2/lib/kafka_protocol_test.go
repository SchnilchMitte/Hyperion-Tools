//go:build kafkaprotocol

package lib

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// localKafka. Test setup helper for the optional protocol tests.
// Takes Go's testing handle and starts an isolated Kafka simulator. Returns the loopback address and client and registers both for cleanup.
func localKafka(t *testing.T) (string, *kgo.Client) {
	t.Helper()
	// Enable auto-creation on the fake to test that our clients do not rely on it.
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.AllowAutoTopicCreation())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	address := strings.Join(cluster.ListenAddrs(), ",")
	opts, err := BrokerOptions(address)
	if err != nil {
		t.Fatal(err)
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return address, client
}

// TestKafkaProtocolMissingAndApprovedUpdates. Test entry point. Uses an isolated Kafka simulator to check missing topics, disable implicit creation, and exercise approval and retention updates.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestKafkaProtocolMissingAndApprovedUpdates(t *testing.T) {
	address, client := localKafka(t)
	admin := KafkaAdmin{Client: kadm.NewClient(client)}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if _, err := Test(ctx, address, TestSettings{Messages: 1}); err == nil || !strings.Contains(err.Error(), ControlTopic) {
		t.Fatalf("missing control: %v", err)
	}
	if _, err := OpenTraffic(ctx, address, TrafficSettings{Rate: 1000, Size: 64}); err == nil || !strings.Contains(err.Error(), FlowTopic) {
		t.Fatalf("missing flow: %v", err)
	}
	topics, err := ReadTopics("../topic-configs/benchmark-topics.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := Reconcile(ctx, io.Discard, admin, topics, false, Approval{}); err == nil {
		t.Fatal("missing-topic check unexpectedly passed")
	}
	listed, err := admin.ListTopics(ctx)
	if err != nil || len(listed) != 0 {
		t.Fatalf("read-only actions created topics: %v %v", listed, err)
	}
	if err := Reconcile(ctx, io.Discard, admin, topics, true, Approval{}); err == nil {
		t.Fatal("apply without approval succeeded")
	}
	var preview bytes.Buffer
	if err := Reconcile(ctx, &preview, admin, topics, true, Approval{Yes: true}); err != nil {
		t.Fatalf("%v\n%s", err, &preview)
	}
	if err := Reconcile(ctx, io.Discard, admin, topics, false, Approval{}); err != nil {
		t.Fatal(err)
	}
	changed := topics[0]
	changed.Settings = maps.Clone(changed.Settings)
	changed.Settings["retention.ms"] = "172800000"
	if err := Reconcile(ctx, io.Discard, admin, []Topic{changed}, true, Approval{Yes: true}); err != nil {
		t.Fatal(err)
	}
	if err := Reconcile(ctx, io.Discard, admin, topics, true, Approval{Yes: true}); err == nil || !strings.Contains(err.Error(), "--accept-data-impact") {
		t.Fatalf("shorter retention unexpectedly approved: %v", err)
	}
	if err := Reconcile(ctx, io.Discard, admin, topics, true, Approval{Yes: true, AcceptDataImpact: true}); err != nil {
		t.Fatal(err)
	}
}

// TestKafkaProtocolControlAndFlow. Test entry point. Uses an isolated Kafka simulator to check a control record and both traffic workflows, including cancellation and acknowledged write counts.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestKafkaProtocolControlAndFlow(t *testing.T) {
	address, client := localKafka(t)
	admin := KafkaAdmin{Client: kadm.NewClient(client)}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	topics, err := ReadTopics("../topic-configs/benchmark-topics.json")
	if err != nil {
		t.Fatal(err)
	}
	var preview bytes.Buffer
	if err := Reconcile(ctx, &preview, admin, topics, true, Approval{Yes: true}); err != nil {
		t.Fatalf("%v\n%s", err, &preview)
	}
	stale := &kgo.Record{Topic: ControlTopic, Key: []byte("previous-run:1"), Value: []byte("stale")}
	if err := client.ProduceSync(ctx, stale).FirstErr(); err != nil {
		t.Fatal(err)
	}
	once, err := Test(ctx, address, TestSettings{Messages: 1})
	if err != nil || once.Baseline == nil || once.Baseline.Success != 1 || once.Baseline.Attempted != 1 || once.Baseline.Consume == nil {
		t.Fatalf("smoke result %+v error %v", once, err)
	}
	flowSettings := TrafficSettings{Rate: 500, Size: 64}
	combined, err := Test(ctx, address, TestSettings{WithLoad: true, Duration: 250 * time.Millisecond, Flow: flowSettings})
	if err != nil || combined.Baseline == nil || combined.Loaded == nil || combined.Flow == nil || combined.Difference == nil || combined.DuringLoadAcks <= 0 {
		t.Fatalf("combined result %+v error %v", combined, err)
	}
	standalone, err := OpenTraffic(ctx, address, flowSettings)
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close()
	run := make(chan struct{})
	trafficCtx, stop := context.WithCancel(ctx)
	defer stop()
	var traffic TrafficResult
	var runErr error
	go func() {
		defer close(run)
		traffic, runErr = standalone.Run(trafficCtx, 10*time.Second)
	}()
	select {
	case <-standalone.ready:
		stop()
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	<-run
	if runErr != nil || traffic.Acked <= 0 || traffic.Reason != "stopped by caller" || traffic.Unconfirmed != 0 {
		t.Fatalf("standalone cancellation: %+v, %v", traffic, runErr)
	}
	offsets, err := admin.ListEndOffsets(ctx, FlowTopic)
	if err == nil {
		err = offsets.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	var written int64
	for _, o := range offsets[FlowTopic] {
		written += o.Offset
	}
	if want := combined.Flow.Acked + traffic.Acked; written != want {
		t.Fatalf("flow records %d, expected %d acknowledged writes", written, want)
	}
}

// TestKafkaProtocolUnavailableBroker. Test entry point. Checks that attempting a measurement after an isolated simulator stops returns an error.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestKafkaProtocolUnavailableBroker(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	address := cluster.ListenAddrs()[0]
	cluster.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	result, err := Test(ctx, address, TestSettings{Messages: 1})
	if err == nil || result.Baseline != nil || !errors.Is(ctx.Err(), context.DeadlineExceeded) && result.Error == "" {
		t.Fatalf("unavailable broker reported successful: %+v %v", result, err)
	}
}
