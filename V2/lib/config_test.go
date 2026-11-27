package lib

import (
	"crypto/sha256"
	"fmt"
	"os"
	"strings"
	"testing"
)

// TestSuppliedTopicFiles. Test entry point. Checks the expected names and replication factors and verifies the original bundled settings files by SHA-256.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestSuppliedTopicFiles(t *testing.T) {
	for _, test := range []struct {
		file, digest string
		names        string
	}{
		{"kafka-topics.json", "35948c0af45b767b6d3fc23611ed39b546bf338ae203ec9549b5df5ebbce70fe", "net.telemetry.device.v1 net.telemetry.interface.v1 net.flow.sample.v1 net.topology.node.v1 net.topology.link.v1 net.state.device.v1 net.state.interface.v1 net.control.intent.v1 net.control.command.v1 net.control.result.v1 net.control.verification.v1 net.health.heartbeat.v1 net.health.component.v1 net.experiment.event.v1 net.dlq.v1"},
		{"benchmark-topics.json", "30a223de504fc3b55c5311f945a8df43b0816cb5ec05ca25d69df2c9815b7c80", "bench.control.v1 bench.flow.v1"},
	} {
		t.Run(test.file, func(t *testing.T) {
			data, err := os.ReadFile("../topic-configs/" + test.file)
			if err != nil {
				t.Fatal(err)
			}
			topics, err := ParseTopics(data)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, item := range topics {
				if item.Replicas != 1 {
					t.Errorf("%s replication is %d", item.Name, item.Replicas)
				}
				names = append(names, item.Name)
			}
			if got := strings.Join(names, " "); got != test.names {
				t.Fatalf("names: %s", got)
			}
			if got := fmt.Sprintf("%x", sha256.Sum256(data)); got != test.digest {
				t.Fatalf("bundled config no longer matches the authoritative settings: %s", got)
			}
		})
	}
}

// TestConfigRejectsInvalidInput. Test entry point. Checks rejection of malformed or contradictory topic definitions and duplicate values.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestConfigRejectsInvalidInput(t *testing.T) {
	base := `{"name":"bench.control.v1","partitions":1,"replication_factor":1,"configs":{"cleanup.policy":"delete","retention.bytes":"123"}}`
	wrap := func(s string) string { return `{"version":1,"topics":[` + s + `]}` }
	for label, doc := range map[string]string{
		"duplicate topic":      wrap(base + "," + base),
		"duplicate JSON field": wrap(strings.Replace(base, `"partitions":1`, `"partitions":2,"Partitions":1`, 1)),
		"zero replicas":        wrap(strings.Replace(base, `"replication_factor":1`, `"replication_factor":0`, 1)),
		"missing partitions":   wrap(strings.Replace(base, `"partitions":1,`, "", 1)),
		"numeric config":       wrap(strings.Replace(base, `"123"`, `123`, 1)),
		"null config":          wrap(strings.Replace(base, `"123"`, `null`, 1)),
		"noncanonical config":  wrap(strings.Replace(base, `"123"`, `"0123"`, 1)),
		"internal topic":       wrap(strings.Replace(base, "bench.control.v1", "__consumer_offsets", 1)),
		"compact retention":    wrap(strings.Replace(base, `"delete"`, `"compact"`, 1)),
		"broker setting":       wrap(strings.Replace(base, `"retention.bytes":"123"`, `"auto.create.topics.enable":"false"`, 1)),
		"trailing JSON":        wrap(base) + "{}",
		"bad policy":           wrap(strings.Replace(base, `"delete"`, `"destroy"`, 1)),
		"incomplete JSON":      "{",
	} {
		t.Run(label, func(t *testing.T) {
			if _, err := ParseTopics([]byte(doc)); err == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
}
