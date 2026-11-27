package topicconfig

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
)

type Topic struct {
	Name        string            `json:"name"`
	Partitions  int32             `json:"partitions"`
	Replication int16             `json:"replication_factor"`
	Configs     map[string]string `json:"configs"`
}

type TopicConfig struct {
	Version int     `json:"version"`
	Topics  []Topic `json:"topics"`
}

var topicName = regexp.MustCompile("^[a-zA-Z0-9._-]{1,249}$")
var configName = regexp.MustCompile("^[a-z][a-z0-9._-]*$")

// Load. File-level entry point for configuration loading, called by the topic admin command.
// Takes a JSON file path. Returns the parsed topic configuration or a file or validation error.
func Load(path string) (TopicConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return TopicConfig{}, err
	}
	return Parse(data)
}

// uniqueObjects prevents encoding/json from silently overwriting duplicate keys.
// uniqueObjects. Recursive parsing helper called by Parse to catch property names that appear twice.
// Takes a decoder positioned at a JSON value and a property path for diagnostics. Consumes the value and returns an error if it is invalid.
func uniqueObjects(d *json.Decoder, path string) error {
	token, err := d.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('{'):
		seen := map[string]bool{}
		for d.More() {
			key, err := d.Token()
			if err != nil {
				return err
			}
			name := key.(string)
			if seen[name] {
				return fmt.Errorf("%s.%s: duplicate JSON key", path, name)
			}
			seen[name] = true
			if err := uniqueObjects(d, path+"."+name); err != nil {
				return err
			}
		}
	case json.Delim('['):
		for i := 0; d.More(); i++ {
			if err := uniqueObjects(d, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	default:
		return nil
	}
	_, err = d.Token()
	return err
}

// Parse. Parsing helper called by Load and by tests that provide JSON directly.
// Takes raw JSON bytes. Returns a topic configuration and an error if the structure or topic settings fail validation.
func Parse(data []byte) (TopicConfig, error) {
	var m TopicConfig
	if err := uniqueObjects(json.NewDecoder(bytes.NewReader(data)), "config"); err != nil {
		return m, err
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&m); err != nil {
		return m, err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return m, fmt.Errorf("expected exactly one JSON document")
	}
	if m.Version != 1 || len(m.Topics) == 0 {
		return m, fmt.Errorf("topic config requires version 1 and at least one topic")
	}
	seen := map[string]bool{}
	for _, t := range m.Topics {
		if !topicName.MatchString(t.Name) || t.Name == "." || t.Name == ".." || strings.HasPrefix(t.Name, "__") {
			return m, fmt.Errorf("invalid or reserved topic name %q", t.Name)
		}
		if seen[t.Name] {
			return m, fmt.Errorf("duplicate topic %q", t.Name)
		}
		seen[t.Name] = true
		if t.Partitions < 1 || t.Replication < 1 {
			return m, fmt.Errorf("%s: partitions and replication_factor must be positive", t.Name)
		}
		if err := validateConfigs(t); err != nil {
			return m, err
		}
	}
	return m, nil
}

// validateConfigs. Semantic validation helper called for each topic by Parse.
// Takes one topic and its Kafka settings. Returns an error for malformed or contradictory settings, otherwise nil.
func validateConfigs(t Topic) error {
	policy := t.Configs["cleanup.policy"]
	switch policy {
	case "delete", "compact", "delete,compact", "compact,delete":
	default:
		return fmt.Errorf("%s: invalid cleanup.policy %q", t.Name, policy)
	}
	for key, value := range t.Configs {
		if !configName.MatchString(key) || value == "" || strings.TrimSpace(value) != value || key == "auto.create.topics.enable" {
			return fmt.Errorf("%s: invalid topic config %s=%q", t.Name, key, value)
		}
		var min, max int64 = 0, 1<<63 - 1
		switch key {
		case "retention.ms", "retention.bytes":
			if policy == "compact" {
				return fmt.Errorf("%s: %s requires delete cleanup", t.Name, key)
			}
			min = -1
		case "segment.ms", "delete.retention.ms", "min.compaction.lag.ms", "segment.jitter.ms":
			if key == "segment.ms" {
				min = 1
			}
		case "max.compaction.lag.ms":
			min = 1
		case "segment.bytes":
			min, max = 1<<20, 1<<31-1
		case "segment.index.bytes":
			min, max = 4, 1<<31-1
		case "compression.type":
			switch value {
			case "uncompressed", "producer", "gzip", "snappy", "lz4", "zstd":
				continue
			default:
				return fmt.Errorf("%s: invalid %s=%q", t.Name, key, value)
			}
		case "message.timestamp.type":
			if value != "CreateTime" && value != "LogAppendTime" {
				return fmt.Errorf("%s: invalid %s=%q", t.Name, key, value)
			}
			continue
		case "unclean.leader.election.enable", "preallocate":
			if value != "true" && value != "false" {
				return fmt.Errorf("%s: invalid %s=%q", t.Name, key, value)
			}
			continue
		case "max.message.bytes":
			max = 1<<31 - 1
		case "min.insync.replicas":
			min, max = 1, int64(t.Replication)
		case "min.cleanable.dirty.ratio":
			ratio, err := strconv.ParseFloat(value, 64)
			if err != nil || !(ratio >= 0 && ratio <= 1) {
				return fmt.Errorf("%s: invalid %s=%q", t.Name, key, value)
			}
			continue
		default:
			// Kafka validates additional topic-specific properties on creation.
			continue
		}
		number, err := strconv.ParseInt(value, 10, 64)
		if err != nil || number < min || number > max || strconv.FormatInt(number, 10) != value {
			return fmt.Errorf("%s: invalid %s=%q (expected integer between %d and %d)", t.Name, key, value, min, max)
		}
	}
	low, hasLow := t.Configs["min.compaction.lag.ms"]
	high, hasHigh := t.Configs["max.compaction.lag.ms"]
	if hasLow && hasHigh {
		a, _ := strconv.ParseInt(low, 10, 64)
		b, _ := strconv.ParseInt(high, 10, 64)
		if a > b {
			return fmt.Errorf("%s: min.compaction.lag.ms exceeds max.compaction.lag.ms", t.Name)
		}
	}
	return nil
}
