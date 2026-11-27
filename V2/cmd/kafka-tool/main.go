package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"thesis/kafka-toolkit/v2/lib"
)

// main. Entry point. Routes process signals to cancellation and passes terminal arguments and streams to run.
// Takes no Go arguments. Prints command errors to standard error and exits with status 1 on failure.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

// run. Top-level command dispatcher called by main and CLI tests.
// Takes cancellation, terminal arguments, input and output streams. Runs topics, test, or traffic and returns any error.
func run(ctx context.Context, args []string, in io.Reader, out, errOut io.Writer) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" {
		fmt.Fprintln(out, "Kafka Toolkit V2\n  kafka-tool topics {validate|check|apply}  Read or reconcile topic settings\n  kafka-tool test [--once | --messages N | --with-load]  Measure Kafka control latency\n  kafka-tool traffic  Generate synthetic flow traffic\nUse --help after a command for its options.")
		return nil
	}
	switch args[0] {
	case "topics":
		return topics(ctx, args[1:], in, out, errOut)
	case "test":
		return test(ctx, args[1:], out, errOut)
	case "traffic":
		return traffic(ctx, args[1:], out, errOut)
	default:
		return fmt.Errorf("unknown command %q; see kafka-tool --help", args[0])
	}
}

// flags. Command setup helper. Takes a command name and diagnostic writer. Returns a Go flag set configured to return parsing errors to the caller.
func flags(name string, out io.Writer) *flag.FlagSet {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(out)
	return f
}

// parse. Argument validation helper. Takes a flag set and terminal arguments, fills the flag values, and returns an error for bad flags or unexpected positional arguments.
func parse(f *flag.FlagSet, args []string) error {
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", f.Arg(0))
	}
	return nil
}

// topics. Topics command handler. Chooses offline validation, a broker check, or approved reconciliation.
// Takes cancellation, arguments, and terminal streams. Reads the settings file, writes status or prompts, and returns any error.
func topics(ctx context.Context, args []string, in io.Reader, out, errOut io.Writer) error {
	mode := ""
	if len(args) > 0 {
		mode = args[0]
	}
	if mode == "" || mode == "--help" || mode == "-h" {
		fmt.Fprintln(out, "Usage: kafka-tool topics {validate|check|apply} [options]")
		fmt.Fprintln(out, "validate works offline. check reads Kafka. apply previews changes and requires approval.")
		fmt.Fprintln(out, "Use --help after validate, check, or apply to see its options.")
		return nil
	}
	switch mode {
	case "validate", "check", "apply":
	default:
		return fmt.Errorf("unknown topics action %q", mode)
	}
	f := flags("topics "+mode, errOut)
	file := f.String("file", "topic-configs/kafka-topics.json", "JSON file containing Kafka topic settings")
	brokers := lib.DefaultBroker
	if mode != "validate" {
		f.StringVar(&brokers, "brokers", brokers, "Kafka address or comma-separated addresses")
	}
	approval := lib.Approval{}
	if mode == "apply" {
		f.BoolVar(&approval.Yes, "yes", false, "approve the displayed changes without a prompt")
		f.BoolVar(&approval.AcceptDataImpact, "accept-data-impact", false, "allow changes marked DATA IMPACT; still requires approval")
		approval.Confirm = func(ctx context.Context) (bool, error) { return confirm(ctx, in, out) }
	}
	if err := parse(f, args[1:]); err != nil {
		return err
	}
	desired, err := lib.ReadTopics(*file)
	if err != nil {
		return err
	}
	if mode == "validate" {
		_, err = fmt.Fprintf(out, "Valid: %s (%d topics)\n", *file, len(desired))
		return err
	}
	opts, err := lib.BrokerOptions(brokers)
	if err != nil {
		return err
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	admin := kadm.NewClient(client)
	admin.SetTimeoutMillis(4000)
	fmt.Fprintf(out, "Kafka %s | %s\n", brokers, *file)
	return lib.Reconcile(ctx, out, lib.KafkaAdmin{Client: admin}, desired, mode == "apply", approval)
}

// confirm. Approval helper called by topics apply. Prompts the operator and waits for an exact yes.
// Takes cancellation, an input reader, and a prompt writer. Returns whether approval was given, plus any error. It performs no Kafka writes.
func confirm(ctx context.Context, in io.Reader, out io.Writer) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if _, err := fmt.Fprint(out, "Type yes to apply the displayed changes: "); err != nil {
		return false, err
	}
	// Reading stdin can block. The command returns promptly when interrupted.
	answer := make(chan bool, 1)
	go func() {
		line, err := bufio.NewReader(io.LimitReader(in, 1024)).ReadString('\n')
		answer <- (err == nil || errors.Is(err, io.EOF)) && strings.TrimSpace(line) == "yes"
	}()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case yes := <-answer:
		if err := ctx.Err(); err != nil {
			return false, err
		}
		return yes, nil
	}
}

// test. Test command handler. Turns flags into measurement settings and runs the single, repeated, or combined benchmark.
// Takes cancellation, arguments, and output streams. Prints measurements and writes a JSON report. Returns a measurement or reporting error.
func test(ctx context.Context, args []string, out, errOut io.Writer) error {
	f := flags("test", errOut)
	brokers := f.String("brokers", lib.DefaultBroker, "Kafka address or comma-separated addresses")
	once := f.Bool("once", false, "send and receive one control message (the default)")
	messages := f.Int("messages", 1, "number of sequential control messages")
	withLoad := f.Bool("with-load", false, "compare baseline and automatically managed synthetic flow traffic")
	duration := f.Duration("duration", 15*time.Second, "duration of each phase in --with-load mode")
	rate := f.Int("flow-rate", 1000, "target flow records per second in --with-load mode")
	size := f.Int("flow-size", 512, "flow payload bytes in --with-load mode")
	if err := parse(f, args); err != nil {
		return err
	}
	explicit := map[string]bool{}
	f.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	if *withLoad && (*once || explicit["messages"]) || *once && explicit["messages"] {
		return fmt.Errorf("choose one mode: --once, --messages, or --with-load")
	}
	if !*withLoad && (explicit["duration"] || explicit["flow-rate"] || explicit["flow-size"]) {
		return fmt.Errorf("--duration, --flow-rate and --flow-size are for --with-load")
	}
	settings := lib.TestSettings{Messages: *messages, WithLoad: *withLoad, Duration: *duration, Flow: lib.TrafficSettings{Rate: *rate, Size: *size}}
	if *withLoad {
		settings.Messages = 0
		if err := settings.Flow.Validate(); err != nil {
			return err
		}
		fmt.Fprintf(out, "Running baseline, then synthetic Kafka flow load (up to %s per phase).\n", *duration)
	}
	result, err := lib.Test(ctx, *brokers, settings)
	path := "kafka-test-" + result.RunID + ".json"
	reportErr := writeReport(path, result)
	if err == nil && reportErr == nil {
		fmt.Fprintln(out, "PASS")
	} else {
		fmt.Fprintln(out, "FAIL")
	}
	printPhase(out, "Baseline", result.Baseline)
	printPhase(out, "With load", result.Loaded)
	if d := result.Difference; d != nil {
		fmt.Fprintf(out, "Loaded minus baseline (ms)  consume p50 %+.3f  p95 %+.3f  p99 %+.3f | ack p50 %+.3f  p95 %+.3f  p99 %+.3f\n",
			d.ConsumeP50, d.ConsumeP95, d.ConsumeP99, d.AckP50, d.AckP95, d.AckP99)
	}
	if result.Flow != nil {
		printTraffic(out, *result.Flow)
		fmt.Fprintf(out, "During loaded control measurements: %d flow acknowledgements (%.1f records/s)\n",
			result.DuringLoadAcks, result.DuringLoadRate)
	}
	if reportErr == nil {
		fmt.Fprintln(out, "JSON result:", path)
	}
	return errors.Join(err, reportErr)
}

// writeReport. Report helper used by the test command.
// Takes a destination path and test result. Creates a new JSON file, refuses to overwrite an existing file, and returns any write or close error.
func writeReport(path string, result lib.TestResult) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	err = encoder.Encode(result)
	return errors.Join(err, file.Close())
}

// printPhase. Console helper for the test command.
// Takes an output writer, a phase label, and an optional phase result. Prints counts and available latency summaries. Returns nothing.
func printPhase(out io.Writer, label string, p *lib.Phase) {
	if p == nil {
		return
	}
	fmt.Fprintf(out, "%-10s attempted %d | successful %d | failed %d | timeouts %d\n", label, p.Attempted, p.Success, p.Failed, p.TimedOut)
	if p.Consume != nil {
		printLatency(out, "send to consume", p.Consume)
		printLatency(out, "producer ack", p.Ack)
	}
}

// printLatency. Console helper called by printPhase. Takes an output writer, a label, and latency statistics. Prints milliseconds and returns nothing.
func printLatency(out io.Writer, label string, s *lib.Latency) {
	fmt.Fprintf(out, "  %-16s ms  min %.3f  mean %.3f  p50 %.3f  p95 %.3f  p99 %.3f  max %.3f\n", label, s.Min, s.Mean, s.P50, s.P95, s.P99, s.Max)
}

// traffic. Traffic command handler. Opens the shared generator and runs it on its own.
// Takes cancellation, terminal arguments, and output streams. Prints progress and delivery totals, then returns any run error.
func traffic(ctx context.Context, args []string, out, errOut io.Writer) error {
	f := flags("traffic", errOut)
	brokers := f.String("brokers", lib.DefaultBroker, "Kafka address or comma-separated addresses")
	rate := f.Int("rate", 1000, "target records per second")
	size := f.Int("size", 512, "payload bytes")
	duration := f.Duration("duration", 30*time.Second, "send duration (up to 30m)")
	if err := parse(f, args); err != nil {
		return err
	}
	if *duration < time.Millisecond || *duration > 30*time.Minute {
		return fmt.Errorf("duration must be between 1ms and 30m")
	}
	generator, err := lib.OpenTraffic(ctx, *brokers, lib.TrafficSettings{Rate: *rate, Size: *size})
	if err != nil {
		return err
	}
	defer generator.Close()
	fmt.Fprintf(out, "Sending synthetic Kafka flow traffic to %s. Ctrl+C stops sends and drains pending records.\n", lib.FlowTopic)
	result, err := generator.Run(ctx, *duration)
	if ctx.Err() != nil {
		result.Reason = "interrupted"
	}
	printTraffic(out, result)
	return err
}

// printTraffic. Console helper shared by the standalone and combined command output.
// Takes an output writer and traffic results. Prints requested and achieved rates, delivery totals, and stop reason. Returns nothing.
func printTraffic(out io.Writer, r lib.TrafficResult) {
	fmt.Fprintf(out, "Synthetic Kafka flow (producer acknowledgements) | target %d records/s | achieved %.1f records/s | %.2f MiB/s\n", r.Rate, r.RateAchieved, r.BytesPerSecond/(1<<20))
	fmt.Fprintf(out, "  attempted %d | acknowledged %d (%d payload bytes) | failed %d | unconfirmed %d | %.2fs including drain | %s\n",
		r.Attempted, r.Acked, r.AckedBytes, r.Failed, r.Unconfirmed, r.Elapsed, r.Reason)
	if r.FirstError != "" {
		fmt.Fprintln(out, "  First delivery error:", r.FirstError)
	}
}
