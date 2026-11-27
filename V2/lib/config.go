package lib

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

type Topic struct {
	Name       string            `json:"name"`
	Partitions int32             `json:"partitions"`
	Replicas   int16             `json:"replication_factor"`
	Settings   map[string]string `json:"configs"`
}

type TopicFile struct {
	Version int     `json:"version"`
	Topics  []Topic `json:"topics"`
}

var topicPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,249}$`)
var settingPattern = regexp.MustCompile(`^[a-z][a-z0-9._-]*$`)

// ReadTopics. File-level entry point used by the topics command.
// Takes a JSON file path and returns validated topic definitions or an error that includes the path when parsing fails.
func ReadTopics(path string) ([]Topic, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	topics, err := ParseTopics(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return topics, nil
}

// Walk the JSON tree once to reject repeated object keys and trailing documents.
// checkJSON. Recursive JSON helper called by ParseTopics. Detects repeated property names before decoding into Go structs.
// Takes a decoder and nesting depth. Consumes one value and returns an error for invalid structure, repeated keys, or excessive nesting.
func checkJSON(d *json.Decoder, depth int) error {
	if depth > 16 {
		return fmt.Errorf("JSON is nested too deeply")
	}
	token, err := d.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	seen := make(map[string]bool)
	for d.More() {
		if delim == '{' {
			raw, err := d.Token()
			if err != nil {
				return err
			}
			key := raw.(string)
			folded := strings.ToLower(key)
			if seen[folded] {
				return fmt.Errorf("duplicate JSON key %q", key)
			}
			seen[folded] = true
		}
		if err := checkJSON(d, depth+1); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}

// ParseTopics. Validation entry point for JSON already in memory.
// Takes raw bytes and returns the validated topic list, or an error describing invalid JSON or topic settings.
func ParseTopics(data []byte) ([]Topic, error) {
	structure := json.NewDecoder(bytes.NewReader(data))
	if err := checkJSON(structure, 0); err != nil {
		return nil, err
	}
	if _, err := structure.Token(); err != io.EOF {
		return nil, fmt.Errorf("expected exactly one JSON document")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var file TopicFile
	if err := decoder.Decode(&file); err != nil {
		return nil, err
	}
	if file.Version != 1 || len(file.Topics) == 0 {
		return nil, fmt.Errorf("expected version 1 and a nonempty topics array")
	}
	seen := map[string]bool{}
	for _, t := range file.Topics {
		if !topicPattern.MatchString(t.Name) || t.Name == "." || t.Name == ".." || strings.HasPrefix(t.Name, "__") {
			return nil, fmt.Errorf("invalid or reserved topic name %q", t.Name)
		}
		if seen[t.Name] {
			return nil, fmt.Errorf("duplicate topic %q", t.Name)
		}
		seen[t.Name] = true
		if t.Partitions <= 0 || t.Replicas <= 0 {
			return nil, fmt.Errorf("%s: partitions and replication_factor must be positive", t.Name)
		}
		if err := validateSettings(t); err != nil {
			return nil, fmt.Errorf("%s: %w", t.Name, err)
		}
	}
	return file.Topics, nil
}

type intRange struct{ min, max int64 }

var integerSettings = map[string]intRange{
	"retention.ms": {-1, 1<<63 - 1}, "retention.bytes": {-1, 1<<63 - 1},
	"segment.ms": {1, 1<<63 - 1}, "segment.bytes": {1 << 20, 1<<31 - 1},
	"segment.index.bytes": {4, 1<<31 - 1}, "segment.jitter.ms": {0, 1<<63 - 1},
	"delete.retention.ms": {0, 1<<63 - 1}, "min.compaction.lag.ms": {0, 1<<63 - 1}, "max.compaction.lag.ms": {1, 1<<63 - 1},
	"max.message.bytes": {0, 1<<31 - 1}, "min.insync.replicas": {1, 1<<15 - 1},
}

var choiceSettings = map[string][]string{
	"compression.type":               {"producer", "uncompressed", "gzip", "snappy", "lz4", "zstd"},
	"message.timestamp.type":         {"CreateTime", "LogAppendTime"},
	"preallocate":                    {"true", "false"},
	"unclean.leader.election.enable": {"true", "false"},
}

// validateSettings. Per-topic validation helper called by ParseTopics.
// Takes one topic's settings and replicas. Returns an error for malformed or inconsistent values covered by offline validation.
func validateSettings(t Topic) error {
	policy := t.Settings["cleanup.policy"]
	if !slices.Contains([]string{"delete", "compact", "delete,compact", "compact,delete"}, policy) {
		return fmt.Errorf("invalid or missing cleanup.policy %q", policy)
	}
	for key, val := range t.Settings {
		if !settingPattern.MatchString(key) || val == "" || strings.TrimSpace(val) != val || key == "auto.create.topics.enable" {
			return fmt.Errorf("invalid topic setting %s=%q", key, val)
		}
		if policy == "compact" && (key == "retention.ms" || key == "retention.bytes") {
			return fmt.Errorf("%s requires delete cleanup", key)
		}
		if bounds, ok := integerSettings[key]; ok {
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n < bounds.min || n > bounds.max || strconv.FormatInt(n, 10) != val {
				return fmt.Errorf("%s must be a whole number in [%d, %d]", key, bounds.min, bounds.max)
			}
			if key == "min.insync.replicas" && n > int64(t.Replicas) {
				return fmt.Errorf("%s exceeds replication_factor", key)
			}
		}
		if choices, ok := choiceSettings[key]; ok && !slices.Contains(choices, val) {
			return fmt.Errorf("invalid %s=%q", key, val)
		}
		if key == "min.cleanable.dirty.ratio" {
			ratio, err := strconv.ParseFloat(val, 64)
			if err != nil || !(ratio >= 0 && ratio <= 1) {
				return fmt.Errorf("%s must be between 0 and 1", key)
			}
		}
	}
	min, _ := strconv.ParseInt(t.Settings["min.compaction.lag.ms"], 10, 64)
	if value, ok := t.Settings["max.compaction.lag.ms"]; ok {
		max, _ := strconv.ParseInt(value, 10, 64)
		if min > max {
			return fmt.Errorf("min.compaction.lag.ms exceeds max.compaction.lag.ms")
		}
	}
	return nil
}
