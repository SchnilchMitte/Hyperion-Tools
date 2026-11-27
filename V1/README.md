# NDT Kafka tooling

Go tools for the existing single-broker Kafka deployment on NUC1. Start with the [file-by-file tutorial](docs/Project-Tutorial.md) to choose a command and see how the project fits together. See [the German operations guide](docs/NUC1-Betrieb.md) for the Compose change, verification, and benchmark procedure.

## Build and validate

Requires Go 1.26.4 or compatible newer Go. Run from the project root on a permitted management-network client. The default bootstrap address is `172.20.202.41:9092`.

```bash
go mod download
go fmt ./...
go vet ./...
go test ./...
mkdir -p bin
for tool in kafka-topic-admin kafka-latency-test kafka-traffic-generator; do
  go build -trimpath -o "bin/$tool" "./cmd/$tool" || break
done
./bin/kafka-topic-admin validate -config topic-configs/kafka-topics.json
./bin/kafka-topic-admin validate -config topic-configs/benchmark-topics.json
```

Expected validation output includes `topic-configs/kafka-topics.json valid (version 1, 15 topics)` and `topic-configs/benchmark-topics.json valid (version 1, 2 topics)`. Use `GOOS=linux GOARCH=amd64 CGO_ENABLED=0` for cross-building after confirming NUC1's architecture. Copy the binaries and the topic settings files to the operator host as needed.

## Initialize and measure

```bash
BROKER=172.20.202.41:9092
./bin/kafka-topic-admin plan -brokers "$BROKER" -config topic-configs/kafka-topics.json
./bin/kafka-topic-admin apply -brokers "$BROKER" -config topic-configs/kafka-topics.json
./bin/kafka-topic-admin check -brokers "$BROKER" -config topic-configs/kafka-topics.json

./bin/kafka-topic-admin plan -brokers "$BROKER" -config topic-configs/benchmark-topics.json
./bin/kafka-topic-admin apply -brokers "$BROKER" -config topic-configs/benchmark-topics.json
./bin/kafka-latency-test -brokers "$BROKER" -count 100 -warmup 10
# For a loaded run, start this in a separate terminal before invoking the same probe.
./bin/kafka-traffic-generator -brokers "$BROKER" -rate 1000 -duration 90s
```

Review the plan before applying. Example status lines are `net.state.device.v1 CORRECT`, `net.flow.sample.v1 MISSING`, and `net.dlq.v1 DRIFTED`. Check and plan return nonzero for missing or drifted topics or broker errors. Apply creates missing topics and verifies the result. Existing drift or a partial failure returns nonzero. The probe puts `messages.csv` and `summary.json` in `results/probe-<run-id>/`. Load prints JSON with acknowledged throughput and outcomes. Each CLI accepts `--help`.

## Design

- **Topic settings files.** Version 1 uses one topic record per name and a string-valued Kafka config map. Offline validation covers the shipped settings, duplicate keys/names, required fields and common Kafka config types and contradictions. Further keys can be passed through unchanged for broker validation. Always review a new key against the target Kafka version. [Kafka topic configuration](https://kafka.apache.org/44/configuration/topic-configs/)
- **Administration.** The pinned franz-go client provides producer and consumer APIs, and its kadm module provides metadata, config sources and creation. Checks compare partitions, replica counts on every partition, and effective values for declared keys. A matching inherited value passes and is labeled with its source. Create races are re-read and checked. Broker auto-creation is configured separately. [franz-go client API](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo) · [franz-go admin API](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kadm)
- **Probe.** Startup snapshots numeric end offsets and assigns them directly before sending any records. The client can fetch records written before its first completed fetch. Each measured send waits for both outcomes or the message deadline before pacing the next send. Produce-to-ack and produce-to-consumer are distinct in-process monotonic durations. Run ID and message ID identify the record. Stats use nearest rank (`ceil(p × n)`) on successful measured observations per endpoint. Counts and CSV rows account for errors, timeouts and skipped sends. Warm-up has separate counters.
- **Load.** One paced sender backs off when the bounded producer queue fills. A seeded pool of 16 immutable payloads bounds memory and makes payload generation repeatable. Throughput uses observed acknowledgements divided by elapsed time including drain. MiB/s counts Kafka value bytes before compression. Probe and load accept configurable names only in their respective `bench.control.*` and `bench.flow.*` namespaces.

## Verification

Unit tests run without Kafka. The operations guide includes a broker smoke test and repeatable baseline/load runs. Use a disposable Kafka 4.4 broker for isolated integration checks. For NUC1, apply only reviewed topic settings and run the data-plane smoke test on the benchmark topic. A single broker with replication factor one provides no broker-level fault tolerance.

