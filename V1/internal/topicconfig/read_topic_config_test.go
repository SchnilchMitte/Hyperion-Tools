package topicconfig

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestBundledManifests. Test entry point. Checks that the supplied settings files load and contain the expected production and benchmark topics.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestBundledManifests(t *testing.T) {
	ndt, err := Load("../../topic-configs/kafka-topics.json")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int32{
		"net.telemetry.device.v1": 4, "net.telemetry.interface.v1": 4, "net.flow.sample.v1": 4,
		"net.topology.node.v1": 1, "net.topology.link.v1": 1, "net.state.device.v1": 1, "net.state.interface.v1": 1,
		"net.control.intent.v1": 1, "net.control.command.v1": 1, "net.control.result.v1": 1, "net.control.verification.v1": 1,
		"net.health.heartbeat.v1": 1, "net.health.component.v1": 1, "net.experiment.event.v1": 1, "net.dlq.v1": 1,
	}
	compacted := map[string]bool{"net.topology.node.v1": true, "net.topology.link.v1": true, "net.state.device.v1": true, "net.state.interface.v1": true, "net.health.component.v1": true}
	if len(ndt.Topics) != len(want) {
		t.Fatalf("got %d topics", len(ndt.Topics))
	}
	for _, topic := range ndt.Topics {
		if topic.Partitions != want[topic.Name] || topic.Replication != 1 || (topic.Configs["cleanup.policy"] == "compact") != compacted[topic.Name] {
			t.Errorf("unexpected topic: %+v", topic)
		}
	}
	b, err := Load("../../topic-configs/benchmark-topics.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Topics) != 2 || b.Topics[0].Name != "bench.control.v1" || b.Topics[1].Name != "bench.flow.v1" {
		t.Fatalf("unexpected benchmark topic config: %+v", b)
	}
}

// TestInvalidManifest. Test entry point. Checks that invalid JSON and invalid topic settings are rejected with useful errors.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestInvalidManifest(t *testing.T) {
	const topic = `{"name":"net.example.v1","partitions":1,"replication_factor":1,"configs":{"cleanup.policy":"delete","retention.bytes":"512"}}`
	doc := func(s string) string { return `{"version":1,"topics":[` + s + `]}` }
	for _, tc := range []struct{ label, data, want string }{
		{"duplicate topic", doc(topic + "," + topic), "duplicate topic"},
		{"duplicate config", doc(strings.Replace(topic, `"retention.bytes":"512"`, `"retention.bytes":"512","retention.bytes":"1024"`, 1)), "duplicate JSON key"},
		{"non-string config", doc(strings.Replace(topic, `"512"`, `512`, 1)), "cannot unmarshal"},
		{"invalid name", doc(strings.Replace(topic, "net.example.v1", "net/example", 1)), "invalid or reserved topic name"},
		{"internal name", doc(strings.Replace(topic, "net.example.v1", "__consumer_offsets", 1)), "reserved"},
		{"cleanup type", doc(strings.Replace(topic, `"delete"`, `"retain"`, 1)), "cleanup.policy"},
		{"contradiction", doc(strings.Replace(topic, `"delete"`, `"compact"`, 1)), "requires delete"},
		{"negative retention", doc(strings.Replace(topic, `"512"`, `"-2"`, 1)), "retention.bytes"},
		{"zero partitions", doc(strings.Replace(topic, `"partitions":1`, `"partitions":0`, 1)), "partitions"},
		{"invalid replicas", doc(strings.Replace(topic, `"replication_factor":1`, `"replication_factor":-1`, 1)), "replication_factor"},
		{"broker config", doc(strings.Replace(topic, `"retention.bytes"`, `"auto.create.topics.enable"`, 1)), "auto.create.topics.enable"},
		{"broken JSON", "{", "EOF"},
		{"trailing document", doc(topic) + "{}", "one JSON document"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			_, err := Parse([]byte(tc.data))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

// TestExtraKafkaConfig. Test entry point. Checks that the parser can accept an additional Kafka setting for Kafka to interpret.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestExtraKafkaConfig(t *testing.T) {
	doc := TopicConfig{Version: 1, Topics: []Topic{{Name: "net.example.v1", Partitions: 1, Replication: 1, Configs: map[string]string{"cleanup.policy": "delete", "compression.type": "zstd"}}}}
	data, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Parse(data); err != nil {
		t.Fatal(err)
	}
}
