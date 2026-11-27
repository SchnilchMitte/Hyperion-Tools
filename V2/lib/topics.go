package lib

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

type TopicState struct {
	ID       [16]byte
	Replicas map[int32]int
	Settings map[string]string
}

type TopicAdmin interface {
	Read(context.Context, string) (*TopicState, error)
	Create(context.Context, Topic) error
	Set(context.Context, string, map[string]string) error
}

type KafkaAdmin struct{ *kadm.Client }

// Read. Kafka adapter method called by the reconciliation helpers. Fetches current metadata and effective settings without changing Kafka.
// Takes cancellation and a topic name. Returns the live state, nil for a missing topic, or an error.
func (k KafkaAdmin) Read(ctx context.Context, name string) (*TopicState, error) {
	// This kadm option bypasses its metadata cache. Reconciliation needs to
	// see fresh metadata after creation and after the approval prompt.
	list, err := k.ListTopics(kadm.WithAuthorizedOps(ctx), name)
	if err != nil {
		return nil, err
	}
	topic, ok := list[name]
	if !ok {
		return nil, fmt.Errorf("broker omitted metadata for %s", name)
	}
	if errors.Is(topic.Err, kerr.UnknownTopicOrPartition) {
		return nil, nil
	}
	if topic.Err != nil {
		return nil, topic.Err
	}
	if topic.IsInternal {
		return nil, fmt.Errorf("refusing internal Kafka topic")
	}
	state := &TopicState{ID: topic.ID, Replicas: map[int32]int{}, Settings: map[string]string{}}
	for id, p := range topic.Partitions {
		if p.Err != nil {
			return nil, fmt.Errorf("partition %d: %w", id, p.Err)
		}
		state.Replicas[id] = len(p.Replicas)
	}
	configs, err := k.DescribeTopicConfigs(ctx, name)
	if err != nil {
		return nil, err
	}
	for _, res := range configs {
		if res.Name != name {
			continue
		}
		if res.Err != nil {
			return nil, fmt.Errorf("%w: %s", res.Err, res.ErrMessage)
		}
		for _, cfg := range res.Configs {
			if cfg.Value != nil {
				state.Settings[cfg.Key] = *cfg.Value
			}
		}
		return state, nil
	}
	return nil, fmt.Errorf("broker omitted settings")
}

// Create. Kafka adapter method called by Reconcile after approval for a missing topic.
// Takes cancellation and a topic definition. Sends a create request with its settings and returns the broker error, if any.
func (k KafkaAdmin) Create(ctx context.Context, t Topic) error {
	settings := make(map[string]*string, len(t.Settings))
	for key, value := range t.Settings {
		settings[key] = &value
	}
	res, err := k.CreateTopic(ctx, t.Partitions, t.Replicas, settings, t.Name)
	if err != nil && res.ErrMessage != "" {
		return fmt.Errorf("%w: %s", err, res.ErrMessage)
	}
	return err
}

// Set. Kafka adapter method called after approval for supported existing-topic changes.
// Takes cancellation, a topic name, and the settings to change. Validates and applies only those values, then returns any broker or request error.
func (k KafkaAdmin) Set(ctx context.Context, topic string, values map[string]string) error {
	changes := make([]kadm.AlterConfig, 0, len(values))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		value := values[key]
		changes = append(changes, kadm.AlterConfig{Op: kadm.SetConfig, Name: key, Value: &value})
	}
	for _, method := range []func(context.Context, []kadm.AlterConfig, ...string) (kadm.AlterConfigsResponses, error){k.ValidateAlterTopicConfigs, k.AlterTopicConfigs} {
		res, err := method(ctx, changes, topic)
		if err != nil {
			return err
		}
		item, err := res.On(topic, nil)
		if err != nil {
			return err
		}
		if item.Err != nil {
			return fmt.Errorf("%w: %s", item.Err, item.ErrMessage)
		}
	}
	return nil
}

type settingChange struct {
	Key, Before, After string
	DataImpact         bool
	Blocked            bool
}
type topicChange struct {
	Name     string
	ID       [16]byte
	Missing  bool
	Manual   []string
	Settings []settingChange
}

// policy. Comparison helper called by compare. Takes cleanup-policy text and returns the entries trimmed and sorted for comparison.
func policy(value string) string {
	values := strings.Split(value, ",")
	for i := range values {
		values[i] = strings.TrimSpace(values[i])
	}
	sort.Strings(values)
	return strings.Join(values, ",")
}

// compare. Planning helper used before and after applying changes. Compares the requested settings to live state without writing to Kafka.
// Takes a topic definition and optional live state. Returns whether it is missing, settings that differ, and changes needing manual handling.
func compare(t Topic, current *TopicState) topicChange {
	change := topicChange{Name: t.Name, Missing: current == nil}
	if current == nil {
		return change
	}
	change.ID = current.ID
	if count := len(current.Replicas); count != int(t.Partitions) {
		change.Manual = append(change.Manual, fmt.Sprintf("partitions %d → %d", count, t.Partitions))
	}
	for _, id := range slices.Sorted(maps.Keys(current.Replicas)) {
		if n := current.Replicas[id]; n != int(t.Replicas) {
			change.Manual = append(change.Manual, fmt.Sprintf("partition %d replication factor %d → %d", id, n, t.Replicas))
		}
	}
	for _, key := range slices.Sorted(maps.Keys(t.Settings)) {
		want := t.Settings[key]
		have, ok := current.Settings[key]
		if ok && (have == want || (key == "cleanup.policy" && policy(have) == policy(want))) {
			continue
		}
		item := settingChange{Key: key, Before: have, After: want, Blocked: !ok}
		if !ok {
			item.Before = "<unavailable>"
		}
		switch key {
		case "cleanup.policy", "segment.ms", "segment.bytes":
			item.DataImpact = true
		case "retention.ms", "retention.bytes":
			old, oldErr := strconv.ParseInt(have, 10, 64)
			next, nextErr := strconv.ParseInt(want, 10, 64)
			item.DataImpact = oldErr != nil || nextErr != nil || (next >= 0 && (old < 0 || next < old))
		default:
			item.Blocked = true
		}
		change.Settings = append(change.Settings, item)
	}
	return change
}

// changed. Plan helper. Returns whether the receiver represents a missing topic, a configuration difference, or a manual difference. Takes no additional arguments.
func (c topicChange) changed() bool { return c.Missing || len(c.Manual)+len(c.Settings) > 0 }

// inspectTopics. Read-only helper used to build and verify the plan.
// Takes cancellation, an admin implementation, and desired topics. Returns one comparison per topic or a read error.
func inspectTopics(ctx context.Context, admin TopicAdmin, topics []Topic) ([]topicChange, error) {
	result := make([]topicChange, len(topics))
	for i, t := range topics {
		actual, err := admin.Read(ctx, t.Name)
		if err != nil {
			return nil, fmt.Errorf("inspect %s: %w", t.Name, err)
		}
		result[i] = compare(t, actual)
	}
	return result, nil
}

// printChanges. Report helper. Takes an output writer and the planned changes. Prints per-topic status and returns the number of changed topics, whether any affect data, whether any require manual intervention, and any output error.
func printChanges(w io.Writer, changes []topicChange) (int, bool, bool, error) {
	var output strings.Builder
	count := 0
	var risky, manual bool
	for _, c := range changes {
		switch {
		case c.Missing:
			fmt.Fprintf(&output, "MISSING   %s (create)\n", c.Name)
		case c.changed():
			fmt.Fprintf(&output, "DIFFERENT %s\n", c.Name)
		default:
			fmt.Fprintf(&output, "OK        %s\n", c.Name)
		}
		if c.changed() {
			count++
		}
		for _, note := range c.Manual {
			fmt.Fprintf(&output, "  manual intervention: %s\n", note)
			manual = true
		}
		for _, s := range c.Settings {
			tag := ""
			if s.DataImpact {
				tag = " [DATA IMPACT]"
				risky = true
			}
			if s.Blocked {
				tag += " [manual intervention]"
				manual = true
			}
			fmt.Fprintf(&output, "  %s: %q → %q%s\n", s.Key, s.Before, s.After, tag)
		}
	}
	_, err := io.WriteString(w, output.String())
	return count, risky, manual, err
}

type Approval struct {
	Yes              bool
	AcceptDataImpact bool
	Confirm          func(context.Context) (bool, error)
}

// Reconcile evaluates and displays the complete plan before any mutation.
// Reconcile. Topic management entry point called by the topics command. Displays a snapshot of the plan and checks approval before writing.
// Takes cancellation, an output writer, an admin implementation, desired topics, the apply switch, and approval options. Returns any comparison, approval, update, or verification error.
func Reconcile(ctx context.Context, out io.Writer, admin TopicAdmin, topics []Topic, apply bool, approval Approval) error {
	plan, err := inspectTopics(ctx, admin, topics)
	if err != nil {
		return err
	}
	count, risky, manual, err := printChanges(out, plan)
	if err != nil {
		return fmt.Errorf("display topic plan: %w", err)
	}
	if count == 0 {
		return nil
	}
	if !apply {
		return fmt.Errorf("%d topic(s) missing or different", count)
	}
	if manual {
		return fmt.Errorf("no changes made: resolve manual differences or review the settings file first")
	}
	if risky && !approval.AcceptDataImpact {
		return fmt.Errorf("no changes made: data-affecting changes require --accept-data-impact as well as confirmation")
	}
	if risky {
		if _, err := fmt.Fprintln(out, "WARNING: DATA IMPACT settings can change when Kafka removes or compacts existing records."); err != nil {
			return err
		}
	}
	if !approval.Yes {
		if approval.Confirm == nil {
			return fmt.Errorf("no changes made: approval required")
		}
		yes, err := approval.Confirm(ctx)
		if err != nil {
			return err
		}
		if !yes {
			return fmt.Errorf("no changes made: approval declined")
		}
	}
	// Read again after the prompt. A changed preview requires a fresh approval.
	latest, err := inspectTopics(ctx, admin, topics)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(plan, latest) {
		return fmt.Errorf("no changes made: broker state changed after preview; rerun apply")
	}
	var failures error
	for i, c := range plan {
		if err := ctx.Err(); err != nil {
			failures = errors.Join(failures, err)
			break
		}
		switch {
		case c.Missing:
			err = admin.Create(ctx, topics[i])
			// A concurrent creation is acceptable only if the final verification matches.
			if errors.Is(err, kerr.TopicAlreadyExists) {
				err = nil
			}
		case len(c.Settings) > 0:
			state, readErr := admin.Read(ctx, c.Name)
			if readErr != nil {
				failures = errors.Join(failures, fmt.Errorf("recheck %s: %w", c.Name, readErr))
				continue
			}
			if !reflect.DeepEqual(c, compare(topics[i], state)) {
				failures = errors.Join(failures, fmt.Errorf("%s changed since approval; skipped update", c.Name))
				continue
			}
			values := make(map[string]string, len(c.Settings))
			for _, s := range c.Settings {
				values[s.Key] = s.After
			}
			err = admin.Set(ctx, c.Name, values)
		default:
			continue
		}
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("apply %s: %w", c.Name, err))
		}
	}
	_, reportErr := fmt.Fprintln(out, "Verification")
	verifyCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var post []topicChange
	for {
		post, err = inspectTopics(verifyCtx, admin, topics)
		if err != nil {
			break
		}
		if !slices.ContainsFunc(post, topicChange.changed) || failures != nil {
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
	if post != nil {
		remaining, _, _, outputErr := printChanges(out, post)
		reportErr = errors.Join(reportErr, outputErr)
		if remaining != 0 {
			failures = errors.Join(failures, fmt.Errorf("%d topic(s) still missing or different", remaining))
		}
	}
	return errors.Join(failures, err, reportErr)
}
