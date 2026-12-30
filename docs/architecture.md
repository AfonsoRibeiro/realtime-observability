# Architecture decisions

One repository and one Go module, with four separate programs. Each has its own image and is deployed and scaled independently.

| Program | Purpose |
|---|---|
| aggregator | Groups messages with the same key within a time window |
| parser | Transforms messages using jq filters |
| monitors | Computes metrics over time windows and emits alarms or reports |
| indexer | Writes messages from Pulsar to Elasticsearch or ClickHouse in bulk |

```mermaid
flowchart LR
    S[Source topics] --> A[Aggregator]
    A --> P[Parser]
    P --> M[Monitors]
    P --> IE["Indexer<br/>(Elasticsearch)"]
    P --> IC["Indexer<br/>(ClickHouse)"]
    M --> AL[Alarm topic]
    IE --> ES[(Elasticsearch)]
    IC --> CH[(ClickHouse)]
    ES --> G[Grafana]
    CH --> G
    A & P & M & IE & IC -. metrics .-> PR[Prometheus]
    PR --> G
```

Every step is optional: programs are connected only through Pulsar topics.

This is a fresh start. There are no existing deployments to migrate, and no compatibility with earlier programs is needed.

## Shared code

Pulsar connections and certificates, configuration, jq loading, logging, metrics and profiling live in shared internal packages. Each program chooses its own subscription type and when to acknowledge. A message is acknowledged only after its result was written successfully, or when it is deliberately dropped.

## Required in every component

Every plan that adds a component includes these in its steps and expected outcomes.

| Requirement | Details |
|---|---|
| Prometheus metrics | Served on `/metrics` through the shared telemetry package. At least: messages received, written, failed, dropped and in progress, plus processing time and the component's own measures. |
| Metric quality | Consistent names, a description for each metric, and no labels with unlimited values such as message IDs or keys. |
| Tests | A test checks that the metrics exist and change as expected. |
| Local deployment | Prometheus runs in the local kind cluster and collects from every deployed component. |
| Documentation | Each component's metrics are listed with their meaning, ready for the dashboards. |

## Indexer

- Written from scratch in Go with the official Elasticsearch and ClickHouse clients. No code is copied from the existing Java program.
- Behaviour to keep: bulk writes, acknowledging only what the destination accepted, retrying individual failures, a dead-letter topic, and optional protection against duplicates.
- One program and one image, with the destination chosen by configuration. Reading, batching, retries and acknowledgements are shared; only the writing differs.
- Each running instance writes to one destination. To fill both, run two instances with different Pulsar subscriptions, so an outage or slowdown in one does not hold back the other.
- The destinations differ in ways the design must handle:
  - Elasticsearch accepts or rejects each document. ClickHouse normally accepts or rejects a whole batch, so bad rows must be isolated before they go to the dead-letter topic.
  - Elasticsearch can create fields on arrival. ClickHouse tables and columns must be defined first, along with how message fields map to them.
  - Elasticsearch prevents duplicates with document IDs. In ClickHouse this depends on the table design.
- Elasticsearch is built first, then ClickHouse in its own plan.

## Dashboards

Grafana dashboards are JSON files in `dashboards/`, tested against the Grafana version used in production (12.0.1). Only generic dashboards belong here: real ones are kept outside this repository.

## Versions

Use the latest stable release of each dependency and service, including Elasticsearch and ClickHouse. Pin the exact version when a plan starts, never `latest`, so builds and tests are repeatable.
