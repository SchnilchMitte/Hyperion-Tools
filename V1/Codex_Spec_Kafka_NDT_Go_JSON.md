# Codex task: Spec-driven Kafka NDT V1 tooling (Go + JSON)

You are acting as a senior Go/Kafka engineer. **Design and implement the solution from the requirements below; do not reproduce an earlier implementation line for line.** You own the design choices, code structure, API selection, error handling, and tests. Prefer the simplest reliable architecture that satisfies the acceptance criteria. Explain important trade-offs in a short design note.

## Context and scope

This is the Kafka infrastructure for a master's thesis on a Network Digital Twin (NDT). The infrastructure is already deployed on **NUC1 (Ubuntu 22.04)** using Docker Engine / Compose, running **Apache Kafka 4.4.0**, single-node **KRaft** (one broker/controller), container `kafka44`, host networking, persistent bind-mounted data at `/srv/kafka44/data`, and Kafbat UI. Kafka is reachable at `172.20.202.41:9092` from permitted management-network clients. The Kafbat UI is bound to `127.0.0.1:8081` on NUC1 and accessed via SSH forwarding. The legacy native Kafka installation is stopped and retained as reference.

**Do not reinstall Kafka, reformat Kafka storage, change the cluster ID, delete topics, remove volumes, or overwrite the running Compose deployment.** The app must work against the existing broker. Broker-level auto-creation (`auto.create.topics.enable=false`) must be documented and verifiable, but do not pretend the topic tool can change it as a topic setting.

RouteNet / the existing NDT implementation and its integration APIs are currently unknown. In V1 the NDT is expected to maintain its own runtime state. Prepare the compacted state topics, but **do not implement a State Builder or NDT/Ryu integration**. The future Health Monitor is also outside the initial implementation scope; prepare the two health topics only.

The user works mainly in **Go**. Deliver Go-based Kafka administration and benchmark tools with **JSON** topic manifests. Use a maintained Kafka client that supports modern Kafka and administrative APIs; `franz-go` is a strong candidate, but select and justify the library rather than copying an existing sample. Standard Go build/test tooling is preferred; avoid requiring Docker inside the Go tool itself.

## Deliverable A — Declarative topic configuration

Produce a readable, versioned JSON manifest for **exactly the 15 NDT topics** listed below, with **independent per-topic configuration**: name, partition count, replication factor, and Kafka topic configs. Produce a **separate JSON manifest** for the two synthetic benchmark topics. Topic configuration should not be hidden in Go constants.

Use these agreed **initial** settings (not claimed to be performance-optimal). All replication factors = **1**, since the cluster has one broker. `retention.bytes` below is **per partition**, not a hard aggregate disk cap. For delete topics, start with `segment.ms=3600000` (1 h) and `segment.bytes=134217728` (128 MiB), except heartbeat and benchmark-control, which use `segment.bytes=67108864` (64 MiB). For compact-only topics, do not set delete-style retention.

| Topic | Partitions | Cleanup | Retention | `retention.bytes` per partition |
|---|---:|---|---|---|
| `net.telemetry.device.v1` | 4 | delete | 7 days | 2 GiB |
| `net.telemetry.interface.v1` | 4 | delete | 7 days | 2 GiB |
| `net.flow.sample.v1` | 4 | delete | 24 h | 8 GiB |
| `net.topology.node.v1` | 1 | compact | — | — |
| `net.topology.link.v1` | 1 | compact | — | — |
| `net.state.device.v1` | 1 | compact | — | — |
| `net.state.interface.v1` | 1 | compact | — | — |
| `net.control.intent.v1` | 1 | delete | 30 days | 512 MiB |
| `net.control.command.v1` | 1 | delete | 30 days | 512 MiB |
| `net.control.result.v1` | 1 | delete | 30 days | 512 MiB |
| `net.control.verification.v1` | 1 | delete | 30 days | 512 MiB |
| `net.health.heartbeat.v1` | 1 | delete | 24 h | 256 MiB |
| `net.health.component.v1` | 1 | compact | — | — |
| `net.experiment.event.v1` | 1 | delete | 90 days | 1 GiB |
| `net.dlq.v1` | 1 | delete | 30 days | 1 GiB |

Benchmark-only topics, in a **different manifest**:

| Topic | Partitions | Cleanup | Retention | `retention.bytes` per partition |
|---|---:|---|---|---|
| `bench.control.v1` | 1 | delete | 24 h | 256 MiB |
| `bench.flow.v1` | 4 | delete | 24 h | 1 GiB |

The design must support new Kafka topic configuration keys without restructuring the whole project. Validation must reject malformed JSON, duplicate topic names, invalid topic names, unknown/invalid cleanup policies, contradictory or invalid config values, and invalid partition/replication counts. Prefer clear error messages specifying the topic and property. Avoid silently normalizing incorrect configs.

## Deliverable B — Go topic administration CLI

Implement a CLI (suggested name `kafka-topics`) using Kafka's Admin API, driven by the JSON manifest, with these capabilities:

1. **Validate (offline):** Parse and validate a supplied JSON file without contacting Kafka.
2. **Check / plan (read-only):** Query the broker; report every required topic as present/correct, missing, or drifted. Compare partitions, replication factor and the **explicitly declared** topic configs, including broker defaults vs topic-level overrides when relevant. Clearly distinguish effective values from overrides; do not flag irrelevant Kafka defaults as drift. Human-readable report plus a non-zero exit status if required topics are missing/drifted or the broker cannot be checked.
3. **Apply (safe, idempotent):** Create *only missing topics* with their specified settings. Existing topics must never be deleted, recreated, or silently modified. Report drift on existing topics rather than auto-fixing it. Re-running `apply` must not produce harmful changes, and topic-already-exists races should be handled gracefully. After creation, verify the actual state. Non-zero exit on partial failures or remaining drift.
4. Provide configurable brokers/manifest path and sensible timeouts, cancellation, descriptive logs, and helpful `--help`. Prefer non-destructive defaults; **no reset/delete mode**.
5. Do not touch Kafka's internal topics or unrelated existing topics (e.g. `thesis-test`). Benchmark topics must only be created when the benchmark manifest is explicitly selected.

Use dependency-injected abstractions where useful so most behavior can be unit tested without a running Kafka server. Don't overengineer.

## Deliverable C — Go end-to-end Kafka latency probe

Implement a reproducible **low-rate control-path probe** (suggested CLI `kafka-probe`) operating **only on `bench.control.v1` by default**. It must not depend on a working NDT, Ryu adapter, gNMI, or a Protobuf schema.

Requirements:

- Generate messages with a unique run ID and per-message ID; match consumed records to their corresponding sends without mistakenly counting stale records from previous runs. Make consumer startup/readiness and offset behavior explicit so fast messages are not missed.
- Configurable broker address, topic, message count, warm-up count, payload size, request/overall timeouts and useful producer options (at least acknowledgements and batching delay, if supported).
- Measure and distinguish **produce-start → broker acknowledgement observed by client** and **produce-start → matching record observed by consumer**. Prefer monotonic elapsed time within the same process, and do not call either result the full NDT closed-loop latency or an isolated broker-only latency.
- Report count, errors/timeouts, lost/unmatched messages, p50, p95, p99, max, and optionally mean/min, with documented percentile methodology. Warm-up samples must not affect statistics.
- Write per-message **CSV** plus a concise machine-readable run summary (JSON is appropriate), containing test metadata/settings, software version, timestamps, failure counts, and latency measurements. Do not write unbounded logs by default.
- Failed or timed-out messages must not silently disappear from the denominator. Prevent benchmark data from contaminating production topics.
- A sequential mode is appropriate for a latency-sensitive control message; if additional pipelined/batched mode is added, label it clearly and avoid conflating the results.

## Deliverable D — Go synthetic competing-load generator

Implement a separate tool (suggested CLI `kafka-load`) that writes **only to `bench.flow.v1` by default** to simulate high-rate competition for broker resources.

Requirements:

- Configurable target records/s, payload size, duration, producer options (acks, batching/compression as supported), and optional run ID or seed for repeatability.
- Bounded resource usage and backpressure; don't create unlimited goroutines or unbounded in-flight sends if Kafka slows down.
- Report attempted, acknowledged, failed/timed-out records, **achieved** throughput (records/s and MiB/s), and useful delivery/error statistics. Do not label target rate as achieved rate.
- Provide clear controls to stop gracefully and flush within a bounded time.
- Allow running concurrently with the latency probe to compare idle vs loaded p99.
- This is **synthetic Kafka load**, not real sFlow traffic. Make that distinction clear in outputs and docs.

## Deliverable E — Documentation, verification and operational safety

Deliver a concise README plus a **detailed German, Obsidian-compatible Markdown step-by-step guide**. Include exact commands for: inspecting existing NUC1 Docker/Kafka status; backing up Compose and manifests; adding `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` to the Kafka service's environment; safely applying only the Compose config change; verifying the broker is healthy and auto-creation is off; installing/building Go tools; validating, checking, and applying the NDT manifest; explicitly creating benchmark topics; smoke-testing an individual topic; running baseline and loaded measurements; interpreting p50/p95/p99; locating CSV/JSON outputs; checking disk use; and safely repeating initialization after restart or full data reset **without claiming to restore messages**.

Document that:

- Kafka binds on the existing management setup (`172.20.202.41:9092` advertised), Docker uses `network_mode: host`, Kafbat UI stays at `127.0.0.1:8081` via SSH tunnel.
- No installation or modification of the legacy native Kafka reference is needed.
- `cleanup.policy=delete` is the default principle; only topology, future state, and component-health topics use `compact` (five topics).
- Telegraf/gNMI and GoFlow2/sFlow outputs should be **inspected before forcing a common format**. The future Go services may decode JSON or Protobuf as appropriate. Do not invent specific Telegraf/GoFlow2 configs, protobuf schemas, or RouteNet APIs when unavailable. Give discovery/checklist steps and adaptable integration examples instead.
- `net.state.*` topics are intentionally provisioned but unpopulated until a State Builder exists. Heartbeat history is provisioned; a future Health Monitor would derive `net.health.component.v1` and consumers must still check freshness/expiry because a stored `HEALTHY` value does not guarantee current health.
- Benchmarks must be documented with producer/consumer configs, broker load, clock context, topic config, warm-up, sample size and repeat counts. Baseline vs load should use comparable settings. UI polling and other background traffic can influence results.
- One broker with replication factor one has no broker-level fault tolerance. Kafka topic reinitialization does not recover deleted data.

## Quality bar and acceptance criteria

- `go fmt`/`gofmt`, `go vet`, and `go test ./...` succeed; build all provided binaries. Avoid unnecessary runtime dependencies and do not assume Go must be installed on NUC1 if binaries can be cross-compiled for Linux.
- Add meaningful automated tests for JSON validation (valid 15-topic file, duplicates, malformed settings), idempotent create behavior, drift detection, and the latency statistics/correlation logic. Consider an optional integration test against a disposable Kafka broker, but **never point destructive tests at the live NUC1 broker**.
- Separate unit tests from integration tests and describe prerequisites. If the environment lacks a live broker or network/dependencies, report what was actually tested and what remains unverified; do not assert success without evidence.
- Provide a reproducible project structure, explicit Go module/dependency information, example commands, sample expected outputs, and a short explanation of your architectural choices.
- Avoid unrelated features: no web UI, orchestration platform, Schema Registry, Kafka Streams service, State Builder, Health Monitor, Ryu/NDT integration, automatic migration or automatic topic deletion.

## How to work

1. First inspect the existing repository (if present) and any reference guide/implementation kit. Treat them as **context and agreed behavior, not mandatory code to copy**. Preserve existing non-generated user files and data. If no repository files exist, create an independent, cohesive Go project from this spec.
2. Make sensible technical decisions and briefly explain them in a short `DESIGN.md` or README section. Ask only if a missing detail would block safe progress; otherwise implement with documented defaults.
3. Implement all deliverables, tests, and docs. Run the tests/builds that are possible in your environment, fix failures, and explicitly disclose unverified live-Kafka behavior.
4. End with a completion report: created/changed files, commands to run on NUC1, test results, open risks, and a short checklist of what the human operator must review before invoking `apply`.

**Success means an operator can understand and review the JSON plan, safely initialize the existing Kafka cluster, independently measure control-path latency under competing Kafka load, and reproduce the process later — without relying on or modifying the unknown RouteNet/NDT implementation.**
