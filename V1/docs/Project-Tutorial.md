# NDT Kafka project tutorial

Start with the job you want to do. Run the examples from the project root, the folder containing `go.mod`.

| I want to… | Use |
|---|---|
| See how long Kafka keeps data for a particular topic | Open [kafka-topics.json](../topic-configs/kafka-topics.json) and search for the topic name. |
| Check a settings file for mistakes on my laptop | Run `kafka-topic-admin validate`. This works offline. |
| Find which topics are missing or configured differently on NUC1 | Run `kafka-topic-admin plan`. It reads Kafka and prints a comparison. |
| Create the missing topics after reviewing that comparison | Run `kafka-topic-admin apply`. |
| See how long it takes to send and receive a test message | Run `kafka-latency-test`. |
| Make Kafka busy so I can repeat that timing test under traffic | Run `kafka-traffic-generator` in one terminal and `kafka-latency-test` in another. |

A **topic** is a named stream of records in Kafka. A **broker** is the Kafka server that stores and serves them. The topic settings files tell the administration command what settings to expect for each stream. The original specification calls this kind of input a *manifest*. Here, the files and the command option use **topic config** and `-config`.

Use the three commands in `cmd/` for everyday work. The files in `internal/` are Go code that those commands call automatically. Each command is run with `go run ./cmd/<command-name>` from the project root, or as a binary after building it.

## 1. Find your way around the project

### Documentation

| File | What it contains | When to open it |
|---|---|---|
| [Codex_Spec_Kafka_NDT_Go_JSON.md](../Codex_Spec_Kafka_NDT_Go_JSON.md) | The original thesis requirements, topic settings, scope, and acceptance criteria. | When you want to know why a topic or feature exists. |
| [README.md](../README.md) | Build commands, quick-start examples, and design decisions. | When setting up the tools or looking up a command. |
| [docs/NUC1-Betrieb.md](NUC1-Betrieb.md) | The German operations guide for NUC1, from inspecting Compose through running and interpreting benchmarks. | Before operating the live broker or reproducing a measurement. |
| [docs/Project-Tutorial.md](Project-Tutorial.md) | This file-by-file walkthrough and its exercises. | When learning the code or preparing to change it. |

### Configuration and dependencies

| File | What it contains | When to open it |
|---|---|---|
| [topic-configs/kafka-topics.json](../topic-configs/kafka-topics.json) | Kafka settings for each of the 15 project topics, such as partition count, cleanup policy, and retention. | To answer questions like “How long should Kafka keep interface telemetry?” or “How many partitions does this topic use?” |
| [topic-configs/benchmark-topics.json](../topic-configs/benchmark-topics.json) | Settings for `bench.control.v1` and `bench.flow.v1`. | When planning or provisioning the synthetic benchmark topics. |
| [go.mod](../go.mod) | The module path, required Go version, and pinned dependency versions. The Kafka client and admin library come from franz-go. | When installing the toolchain, resolving imports, or upgrading a dependency. |
| [go.sum](../go.sum) | Checksums Go uses to verify downloaded module content. | When reviewing dependency updates. Go maintains this file when you run commands such as `go mod tidy`. |

### Executable commands

Each folder under `cmd/` is a separate executable. Its `main.go` is where execution starts.

| File | What it does | When to use it |
|---|---|---|
| [cmd/kafka-topic-admin/main.go](../cmd/kafka-topic-admin/main.go) | Reads the action you typed, opens the selected topic settings file, and connects to Kafka when that action needs the server. | Open it to see which actions and options the tool accepts. Run the command to check or create topics. |
| [cmd/kafka-latency-test/main.go](../cmd/kafka-latency-test/main.go) | Sets up a producer and a consumer, sends one control record at a time, reads the matching record, and writes the results. | To measure control-path Kafka latency at a low rate. |
| [cmd/kafka-traffic-generator/main.go](../cmd/kafka-traffic-generator/main.go) | Generates repeatable payloads from a seed, paces sends, caps the queue, waits for pending deliveries within a flush deadline, and prints delivery statistics as JSON. | To create competing Kafka traffic while running the probe. |

### Shared code and unit tests

The `internal/` packages hold code used by the commands. Go runs the `*_test.go` files with `go test`.

| File | What it does | When to open it |
|---|---|---|
| [internal/commandsetup/shared_command_setup.go](../internal/commandsetup/shared_command_setup.go) | All three commands use this file to start and stop. If you omit `-brokers`, they use NUC1’s address from here. If you press Ctrl+C, this code tells the running command to stop its work. It also prints errors to the terminal, returns a failure status, and supplies the program version for benchmark reports. | To try a different Kafka server, pass `-brokers host:port` to the command. Edit this file only if you want to change the built-in address or common start/stop behavior for all three tools. |
| [internal/topicconfig/read_topic_config.go](../internal/topicconfig/read_topic_config.go) | Reads the JSON settings into Go. It catches mistakes such as duplicate names, zero partitions, and invalid retention values before a broker operation starts. | If validation rejects a file, open this to see the rule. Change this code if you need to teach the offline checker about an additional Kafka setting. |
| [internal/topicconfig/read_topic_config_test.go](../internal/topicconfig/read_topic_config_test.go) | Checks the bundled topic lists and representative invalid input, including duplicates, malformed settings, and reserved names. It also checks that additional config keys can be supplied. | When changing the schema, validation, or bundled topic settings. |
| [internal/topicadmin/compare_and_create.go](../internal/topicadmin/compare_and_create.go) | Asks Kafka which settings a topic actually has, compares them with the JSON file, prints differences, and creates missing topics during `apply`. | If the command says a topic differs from your file and you want to see exactly what it compares. |
| [internal/topicadmin/compare_and_create_test.go](../internal/topicadmin/compare_and_create_test.go) | Simulates Kafka in memory. It checks that running apply twice creates a topic once, that existing settings are handled correctly, and that creation failures are reported. | To see examples of what should happen before touching a live broker. |
| [internal/benchmark/shared_benchmark_code.go](../internal/benchmark/shared_benchmark_code.go) | Gives the benchmarks shared rules for choosing safe topic names, creating run IDs, and configuring sends. For the latency test it also finds where to start reading, matches a received message to its send, and calculates percentiles. | If you want to understand how the test avoids counting old messages or where the p99 number comes from. |
| [internal/benchmark/shared_benchmark_code_test.go](../internal/benchmark/shared_benchmark_code_test.go) | Checks that benchmark topic guards reject production names, correlation requires the right topic and IDs, and percentile calculations use nearest rank. | When changing the topic guards, record identifiers, or report math. |

## 2. Read and validate a Kafka topic settings file

A **partition** is one piece of a topic’s stream. Kafka preserves record order within a partition. The **replication factor** is the number of copies Kafka stores per partition. The current single broker uses one copy. The top-level `version` describes the JSON format used by the tool.

Open [topic-configs/benchmark-topics.json](../topic-configs/benchmark-topics.json) and find `bench.control.v1`. Its entry requests one partition and one replica. The `configs` object passes Kafka settings as strings. For example, `"retention.ms": "86400000"` sets the time limit to 24 hours. `"retention.bytes": "268435456"` sets the size threshold to 256 MiB per partition.

In `kafka-topics.json`, compare that entry with `net.state.device.v1`. Its `compact` policy tells Kafka to keep the latest value per key through log compaction. For example, if two records carry the same device ID as their key, compaction can remove the older record. Open either JSON file to see the requested settings for each topic.

Run the offline validators.

```text
go run ./cmd/kafka-topic-admin validate -config topic-configs/kafka-topics.json
go run ./cmd/kafka-topic-admin validate -config topic-configs/benchmark-topics.json
```

You should see `15 topics` and `2 topics`. To see how validation works, open `cmd/kafka-topic-admin/main.go`, find `topicconfig.Load`, and follow it to `Parse` in `internal/topicconfig/read_topic_config.go`. The command returns after validation, before opening a Kafka connection.

## 3. Compare a settings file with the Kafka server

```text
go run ./cmd/kafka-topic-admin plan -config topic-configs/kafka-topics.json
```

`plan` and `check` run the same comparison. Use `plan` before creating topics and `check` when verifying an existing setup. Both require a connection to Kafka. Use `-brokers host:port` for a different server, `-timeout` for the total time limit, and `-request-timeout` for the Kafka request budget. `--help` lists the options.

For each topic in the settings file, the code calls `Inspect` to ask Kafka what exists. This happens in `Run` in `internal/topicadmin/compare_and_create.go`. The report can show three common outcomes.

| Status | What it means | What apply does |
|---|---|---|
| `CORRECT` | Partition count, replica counts, and the declared config values match. The report labels each value as inherited or overridden. | Leaves the topic as it is. |
| `MISSING` | Kafka reports that the topic does not exist. | Sends a create request with the settings from the file, then verifies the topic. |
| `DRIFTED` | At least one field listed in the settings file differs from the live topic. | Reports the difference and leaves the existing topic as it is. |

An inherited setting is a server default. An override is a value set directly on that topic. A matching inherited value counts as correct. A plan with missing or drifted topics returns a failure status even when Kafka is reachable.

After reviewing the plan and the [NUC1 operating steps](NUC1-Betrieb.md), use `apply` in place of `plan` to create missing topics. Use `-config topic-configs/benchmark-topics.json` explicitly when setting up benchmark topics.

You can see what happens during a repeated apply using only the fake Kafka admin in the unit test.

```text
go test ./internal/topicadmin -run TestApplyIdempotentAndRace -v
go test ./...
```

Open `internal/topicadmin/compare_and_create_test.go` and find `TestApplyIdempotentAndRace`. It first checks the missing topic, applies twice, and verifies that the fake received just one create call. It repeats the scenario with an already-exists response to exercise the case where another person or process creates the topic first.

## 4. Follow one probe message

Open `cmd/kafka-latency-test/main.go` and follow these steps.

1. `run` reads the flags and creates a unique run ID. It calls `EndOffsets` in `internal/benchmark/shared_benchmark_code.go` to capture each partition’s numeric end offset before sending. The consumer reads from those offsets even if a record is already on the broker when the first fetch completes.
2. `measure` sends a record with the message ID as its key and the run ID in a header. It waits for Kafka’s confirmation while the reader looks for the record. `benchmark.Match` checks the topic, run ID, and message ID so records from an earlier run cannot count as the current message.
3. The producer callback records elapsed time when it observes the acknowledgement. The consumer loop records elapsed time when it sees a matching record. Both measurements use the same start time and the same local monotonic clock.
4. The command writes a row per scheduled record and builds the summary. A successful measured observation contributes to that endpoint’s percentiles. Warm-up outcomes and missing observations are accounted for separately.

To see the percentile rule in a small example, imagine five successful latencies sorted as 1, 2, 3, 4, and 20 ms. The nearest-rank p50 is the third value (3 ms). Both p95 and p99 are the fifth value (20 ms). The small sample makes the tail metrics coarse.

```text
go test ./internal/benchmark -v
```

## 5. Run a smoke test when the benchmark topics exist

This section requires a configured Kafka broker and the topics from `topic-configs/benchmark-topics.json`. For NUC1, follow the [operations guide](NUC1-Betrieb.md) first. The probe command below uses the configured NUC1 default broker. Pass `-brokers` explicitly if you are using a different test broker.

```text
go run ./cmd/kafka-latency-test -count 3 -warmup 1 -output-dir results/tutorial
```

Under `results/tutorial/probe-<run-id>/`, open both generated files.

| Generated file | What to look for |
|---|---|
| `messages.csv` | One row per scheduled message. Look at the phase, UTC send time, ack and consumer durations, and status. A failed endpoint leaves its duration blank and supplies error information. |
| `summary.json` | Run settings, counts for warm-up and measured messages, and latency statistics for each endpoint. Compare the two statistics counts with the number scheduled. |

To follow the load generator, start in `cmd/kafka-traffic-generator/main.go` and find the send loop. It waits for a queue slot before attempting a record. The callback counts the outcome and frees the slot. After the send window, the command flushes within its deadline and reports acknowledged, failed, and unconfirmed deliveries.

With the benchmark topics already provisioned, try a short tutorial load run in one terminal and the probe in another.

```text
go run ./cmd/kafka-traffic-generator -rate 100 -duration 30s
```

Compare the JSON fields `target_records_per_second` and `achieved_records_per_second`. The latter is calculated from acknowledgements over actual elapsed time including drain. For thesis measurements, use the repeated runs and fixed settings in the operations guide.

### Options you can change at the terminal

Run either command with `--help` to see its defaults. A record’s payload is the data portion sent with the message. An acknowledgement is Kafka’s confirmation to the sender.

| What you want to control | Option |
|---|---|
| Which Kafka server or test topic to use | Both commands accept `-brokers host:port` and `-topic`. Latency test topics start with `bench.control.` and traffic generator topics start with `bench.flow.`. |
| How many messages the latency test measures | Use `-count`. Use `-warmup` for initial messages whose timings stay out of the main statistics. |
| How frequently the latency test sends | Use `-interval` for the pause between messages. It sends the next message after the previous measurement finishes and the pause has elapsed. |
| Where and how long the latency test runs | Use `-output-dir` to choose the results folder and `-timeout` to set the overall measurement deadline. |
| How much competing traffic to generate | Use `-rate` for the target messages per second and `-duration` for how long to send. |
| How the traffic generator handles a slow broker | Use `-buffer-records` to cap messages waiting for delivery and `-flush-timeout` to limit how long it waits for pending messages after the send window or Ctrl+C. |
| How to reproduce or label generated traffic | Use `-seed` to repeat the same generated data and `-run-id` to assign a label to a run. Use `-compression` to choose whether and how the traffic is compressed. |
| Message size, send confirmation, and send timing | Both commands accept `-payload-bytes`, `-acks all` or `-acks leader`, `-linger` (the time allowed to gather records into a batch), and `-request-timeout`. |

With `-acks leader`, the broker in charge of the partition confirms the send. With `-acks all`, Kafka waits for all in-sync copies. On NUC1 there is one copy, so either setting still uses a single broker.

## 6. Choose the right file for a change

- To **propose a different topic retention setting**, edit the appropriate JSON topic settings file, then run `validate` and `plan`. An existing topic with the old setting will show drift. Apply will leave that topic in place.
- To **change the sample count or load rate for one run**, use flags such as `-count` or `-rate`. To change a CLI default, open that command’s `main.go`.
- To **change a rule shared by the commands**, open the relevant package under `internal/` and its unit tests. For example, topic comparison lives in `internal/topicadmin/` and percentile calculation lives in `internal/benchmark/`.

