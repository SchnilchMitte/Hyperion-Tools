package commandsetup

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const Version = "1.0.0"
const DefaultBroker = "172.20.202.41:9092"

// Main. Shared command runner called by each executable's main function. Connects Ctrl+C and termination signals to cancellation.
// Takes a command handler, supplies terminal arguments and a context, and exits with status 1 on a command error. It returns no value.
func Main(run func(context.Context, []string) error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && err != flag.ErrHelp {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// ClientOptions. Connection helper called before opening a Kafka client.
// Takes a comma-separated broker list and a network timeout. Returns franz-go options or a validation error.
func ClientOptions(brokers string, timeout time.Duration) ([]kgo.Opt, error) {
	seeds := strings.Split(brokers, ",")
	for _, s := range seeds {
		if s == "" || strings.TrimSpace(s) != s {
			return nil, fmt.Errorf("invalid broker list %q", brokers)
		}
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("request timeout must be positive")
	}
	return []kgo.Opt{kgo.SeedBrokers(seeds...), kgo.RequestTimeoutOverhead(timeout), kgo.RetryTimeout(timeout)}, nil
}
