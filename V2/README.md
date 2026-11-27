# Kafka Toolkit V2

One Go binary for three jobs.

| Command | When to use it |
|---|---|
| `topics` | Check a JSON settings file, compare it with Kafka, or apply reviewed changes. |
| `test` | Send control-like records and measure how long it takes to receive those same records. Add `--with-load` to compare a baseline with synthetic traffic in one command. |
| `traffic` | Send synthetic flow records on their own and see how much traffic Kafka acknowledged. |

[German NUC1 step-by-step guide](docs/NUC1-Anleitung.md)

## Build

From `V2/`, use Go 1.26.4 or newer. The default broker is `172.20.202.41:9092`. For NUC1 itself, select `--brokers 127.0.0.1:9092` if the local listener is reachable. Broker addresses advertised by Kafka must also be reachable.

```bash
go build -trimpath -o kafka-tool ./cmd/kafka-tool
```

To build without installing Go on NUC1, use `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o kafka-tool ./cmd/kafka-tool` on a build machine. Confirm the target architecture first. Copy the executable and the `topic-configs/` directory together. On Windows, build with `-o kafka-tool.exe` and invoke `./kafka-tool.exe` in PowerShell.

## Seven commands to copy

```bash
./kafka-tool topics validate --file topic-configs/kafka-topics.json
./kafka-tool topics check --file topic-configs/kafka-topics.json
./kafka-tool topics apply --file topic-configs/kafka-topics.json
./kafka-tool test --once
./kafka-tool test --messages 1000
./kafka-tool test --with-load --flow-rate 5000 --flow-size 512 --duration 30s
./kafka-tool traffic --rate 5000 --size 512 --duration 30s
```

Before running the last four commands, check and, if needed, apply [benchmark-topics.json](topic-configs/benchmark-topics.json) with the same `topics` commands. It defines `bench.control.v1` and `bench.flow.v1`. [kafka-topics.json](topic-configs/kafka-topics.json) defines the 15 project topics. Each entry contains the topic name, partition count, replication factor, and its own settings. The two supplied files match V1 exactly. Copy a file to experiment with changes so the bundled reference and its regression tests stay reproducible.

`topics validate` works offline. `check` reads the broker and reports `OK`, `MISSING`, or `DIFFERENT`. It exits nonzero if anything needs attention. `apply` previews the changes and asks you to type `yes`; use `--yes` for intentional noninteractive use. Lowering retention, changing cleanup policy, and changing segment size or roll time also require `--accept-data-impact`. Supported existing-topic updates are limited to cleanup, retention, and segment settings from the supplied files. Unknown or unavailable effective values and partition or replica drift need manual review. A blocked item prevents the apply from starting. Apply also verifies the final state. Use one admin session at a time because Kafka config writes have no compare-and-set operation.

`delete` removes old log segments when retention conditions are met. `compact` keeps the latest value per key, subject to normal compaction and tombstone behavior. `retention.bytes` applies to each partition. It is a retention threshold; disk usage also depends on segments, indexes, and cleanup timing. Automatic topic creation is a separate broker setting. See the runbook for how to verify it.

## Read a measurement

- `test --once` prints PASS/FAIL and the elapsed time for one round of sending and receiving. For more samples, use `--messages`. The command writes a compact `kafka-test-<run-id>.json` in the working directory.
- `test --with-load` measures the baseline first. It starts the generator, waits for a flow acknowledgement, then measures control latency with the generator running. `--duration` sets the send-start window **for each phase**. An in-flight control message may take up to four more seconds. The command shuts down the generator and waits for its bounded drain.
- The console and JSON show separate acknowledgement and send-to-consume timings, sample counts and errors, nearest-rank percentiles, flow throughput, and loaded-minus-baseline latency changes. Both latency measurements use a monotonic clock in the client. They cover the Kafka client and broker path, with network and scheduling effects. They do not measure the full NDT loop or isolate broker latency.
- Flow throughput is acknowledged records and payload bytes divided by actual elapsed time including drain. The tool also counts flow acknowledgements observed during the loaded phase. These are producer measurements. No flow consumer is part of the benchmark. The generator sends synthetic Kafka records, and the probe and generator share the same process and host, so local CPU and network contention can contribute.

## Code map

- `cmd/kafka-tool/main.go` handles command options, approval prompts, and console/JSON reports.
- `lib/config.go` validates the JSON. `lib/topics.go` compares desired and live states and applies incremental changes through Kafka.
- `lib/kafka.go` opens Kafka clients and obtains initial offsets. `lib/latency.go` measures and compares phases. `lib/traffic.go` supplies one bounded generator for combined and standalone runs.
- `*_test.go` covers validation, approval and drift, correlation and percentiles, pacing, cancellation, and bounded flow shutdown. Run `go fmt ./...`, `go vet ./...`, and `go test ./...` from `V2/`. To exercise Kafka requests through a loopback simulator, also run `go test -tags kafkaprotocol ./...`. The simulator starts locally on ephemeral ports and requires no live broker.

[V1-SHA256.txt](V1-SHA256.txt) records the original project's relative paths and SHA-256 hashes before it was moved to `V1/`.

The project uses franz-go for its producer, direct-partition consumer, and modern Kafka Admin APIs. [franz-go API](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo) · [Admin API](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kadm)

