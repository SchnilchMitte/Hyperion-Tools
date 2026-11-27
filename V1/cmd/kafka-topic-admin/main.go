package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"thesis/ndt-kafka/internal/commandsetup"
	"thesis/ndt-kafka/internal/topicadmin"
	"thesis/ndt-kafka/internal/topicconfig"
)

// main. Entry point. Starts the topic-admin executable through the shared command runner.
// Takes no Go arguments. The runner reads terminal arguments and sets the process exit status.
func main() { commandsetup.Main(run) }

// run. Command handler called by the shared runner. Selects validate, plan, check, or apply.
// Takes a cancellation context and terminal arguments. Prints results and returns an error if the command fails. Apply can create missing topics.
func run(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("kafka-topic-admin", flag.ContinueOnError)
	path := f.String("config", "topic-configs/kafka-topics.json", "JSON file containing Kafka topic settings")
	brokers := f.String("brokers", commandsetup.DefaultBroker, "comma-separated bootstrap brokers")
	timeout := f.Duration("timeout", time.Minute, "overall broker deadline")
	request := f.Duration("request-timeout", 5*time.Second, "Kafka request retry and network overhead budget")
	f.Usage = func() {
		fmt.Fprintln(f.Output(), "Usage: kafka-topic-admin {validate|check|plan|apply} [flags]")
		fmt.Fprintln(f.Output(), "validate is offline; check and plan are read-only; apply creates missing topics.")
		f.PrintDefaults()
	}
	if len(args) == 0 {
		f.Usage()
		return fmt.Errorf("specify a subcommand")
	}
	mode := args[0]
	if mode == "--help" || mode == "-h" || mode == "help" {
		f.Usage()
		return nil
	}
	switch mode {
	case "validate", "check", "plan", "apply":
	default:
		f.Usage()
		return fmt.Errorf("unknown subcommand %q", mode)
	}
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	m, err := topicconfig.Load(*path)
	if err != nil {
		return fmt.Errorf("%s: %w", *path, err)
	}
	if mode == "validate" {
		fmt.Printf("%s valid (version %d, %d topics)\n", *path, m.Version, len(m.Topics))
		return nil
	}
	if mode == "apply" {
		explicitConfig := false
		f.Visit(func(selected *flag.Flag) {
			if selected.Name == "config" {
				explicitConfig = true
			}
		})
		for _, topic := range m.Topics {
			if !explicitConfig && strings.HasPrefix(topic.Name, "bench.") {
				return fmt.Errorf("%s: benchmark creation requires an explicit -config", topic.Name)
			}
		}
	}
	if *timeout <= 0 {
		return fmt.Errorf("timeout must be positive")
	}
	opts, err := commandsetup.ClientOptions(*brokers, *request)
	if err != nil {
		return err
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	admin := kadm.NewClient(client)
	if *request >= time.Millisecond && *request <= time.Duration(1<<31-1)*time.Millisecond {
		admin.SetTimeoutMillis(int32(*request / time.Millisecond))
	}
	return topicadmin.Run(ctx, os.Stdout, topicadmin.Kafka{Client: admin}, m, mode == "apply")
}
