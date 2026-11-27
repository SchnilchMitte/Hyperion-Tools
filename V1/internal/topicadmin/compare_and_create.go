package topicadmin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"thesis/ndt-kafka/internal/topicconfig"
)

type Config struct {
	Value  *string
	Source kmsg.ConfigSource
}
type Actual struct {
	Replicas map[int32]int
	Configs  map[string]Config
}
type Admin interface {
	Inspect(context.Context, string) (*Actual, error)
	Create(context.Context, topicconfig.Topic) error
}
type Kafka struct{ Client *kadm.Client }

// Inspect. Kafka adapter method used by Run through the Admin interface. Reads metadata and effective topic settings.
// Takes cancellation and a topic name. Returns its live state, nil for a missing topic, or an error when the lookup fails.
func (k Kafka) Inspect(ctx context.Context, name string) (*Actual, error) {
	details, err := k.Client.ListTopics(ctx, name)
	if err != nil {
		return nil, err
	}
	t, ok := details[name]
	if !ok {
		return nil, fmt.Errorf("metadata omitted requested topic %s", name)
	}
	if errors.Is(t.Err, kerr.UnknownTopicOrPartition) {
		return nil, nil
	}
	if t.Err != nil {
		return nil, t.Err
	}
	if t.IsInternal {
		return nil, fmt.Errorf("broker identifies %s as internal", name)
	}
	actual := &Actual{Replicas: map[int32]int{}, Configs: map[string]Config{}}
	for id, p := range t.Partitions {
		if p.Err != nil {
			return nil, fmt.Errorf("partition %d: %w", id, p.Err)
		}
		actual.Replicas[id] = len(p.Replicas)
	}
	resources, err := k.Client.DescribeTopicConfigs(ctx, name)
	if err != nil {
		return nil, err
	}
	for _, r := range resources {
		if r.Name != name {
			continue
		}
		if r.Err != nil {
			return nil, fmt.Errorf("%w: %s", r.Err, r.ErrMessage)
		}
		for _, c := range r.Configs {
			actual.Configs[c.Key] = Config{c.Value, c.Source}
		}
		return actual, nil
	}
	return nil, fmt.Errorf("missing config response for %s", name)
}

// Create. Kafka adapter method used during apply. Requests creation with the configured partitions, replicas, and settings.
// Takes cancellation and a topic definition. Sends a create request to Kafka and returns any error.
func (k Kafka) Create(ctx context.Context, t topicconfig.Topic) error {
	configs := map[string]*string{}
	for key, value := range t.Configs {
		configs[key] = &value
	}
	response, err := k.Client.CreateTopic(ctx, t.Partitions, t.Replication, configs, t.Name)
	if err != nil && response.ErrMessage != "" {
		return fmt.Errorf("%w: %s", err, response.ErrMessage)
	}
	return err
}

// canonical. Comparison helper used by report. Normalizes the order and spacing of cleanup-policy entries.
// Takes a setting name and value. Returns comparable text and leaves other setting values as supplied.
func canonical(key, value string) string {
	if key == "cleanup.policy" {
		entries := strings.Split(value, ",")
		for i := range entries {
			entries[i] = strings.TrimSpace(entries[i])
		}
		sort.Strings(entries)
		return strings.Join(entries, ",")
	}
	return value
}

// inspect. Lookup helper used by Run to add the topic name to a read error.
// Takes cancellation, an admin implementation, and a topic definition. Returns live state, nil for a missing topic, or a contextual error.
func inspect(ctx context.Context, admin Admin, t topicconfig.Topic) (*Actual, error) {
	actual, err := admin.Inspect(ctx, t.Name)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", t.Name, err)
	}
	return actual, nil
}

// report. Display and comparison helper called by Run.
// Takes an output writer, the desired topic, and its live state. Prints the result and returns true only if all declared fields match.
func report(out io.Writer, t topicconfig.Topic, a *Actual) bool {
	if a == nil {
		fmt.Fprintf(out, "%s MISSING\n", t.Name)
		return false
	}
	var details []string
	drift := len(a.Replicas) != int(t.Partitions)
	details = append(details, fmt.Sprintf("partitions=%d (want %d)", len(a.Replicas), t.Partitions))
	ids := make([]int, 0, len(a.Replicas))
	for id := range a.Replicas {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)
	for _, id := range ids {
		n := a.Replicas[int32(id)]
		if n != int(t.Replication) {
			drift = true
			details = append(details, fmt.Sprintf("partition %d replication_factor=%d (want %d)", id, n, t.Replication))
		}
	}
	details = append(details, fmt.Sprintf("expected replication_factor=%d per partition", t.Replication))
	keys := make([]string, 0, len(t.Configs))
	for key := range t.Configs {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		c := a.Configs[key]
		want := t.Configs[key]
		value := "<unavailable>"
		if c.Value != nil {
			value = *c.Value
		}
		source := "inherited / " + c.Source.String()
		if c.Source == kmsg.ConfigSourceDynamicTopicConfig {
			source = "topic override"
		}
		if c.Value == nil || canonical(key, value) != canonical(key, want) {
			drift = true
		}
		details = append(details, fmt.Sprintf("%s effective=%q [%s], want=%q", key, value, source, want))
	}
	status := "CORRECT"
	if drift {
		status = "DRIFTED"
	}
	fmt.Fprintf(out, "%s %s\n  %s\n", t.Name, status, strings.Join(details, "\n  "))
	return !drift
}

// Run. Topic administration entry point called by the CLI for broker operations.
// Takes cancellation, an output writer, the admin client, desired settings, and an apply flag. Writes a report, optionally creates and verifies missing topics, and returns any remaining errors.
func Run(ctx context.Context, out io.Writer, admin Admin, m topicconfig.TopicConfig, apply bool) error {
	var result error
	for _, t := range m.Topics {
		a, err := inspect(ctx, admin, t)
		if err != nil {
			fmt.Fprintf(out, "%s ERROR: %v\n", t.Name, err)
			result = errors.Join(result, err)
			continue
		}
		if a == nil && apply {
			err = admin.Create(ctx, t)
			switch {
			case err == nil:
				fmt.Fprintf(out, "%s CREATE accepted\n", t.Name)
			case errors.Is(err, kerr.TopicAlreadyExists):
				fmt.Fprintf(out, "%s CREATE raced with another writer; verifying\n", t.Name)
			default:
				result = errors.Join(result, fmt.Errorf("%s create: %w", t.Name, err))
			}
			verifyCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			for {
				a, err = inspect(verifyCtx, admin, t)
				if a != nil || err != nil {
					break
				}
				select {
				case <-verifyCtx.Done():
					err = verifyCtx.Err()
				case <-time.After(150 * time.Millisecond):
				}
				if err != nil {
					break
				}
			}
			cancel()
			result = errors.Join(result, err)
		}
		if !report(out, t, a) {
			result = errors.Join(result, fmt.Errorf("%s: missing or drifted", t.Name))
		}
	}
	return result
}
