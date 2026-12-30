# Parser

Reads JSON messages from Pulsar, transforms them with jq filters and writes the results to another topic. Changing how messages are parsed means changing a filter, not the program.

```mermaid
flowchart LR
    S[Source topics] --> P["Parser<br/>(every filter, every message)"]
    P -- "each result" --> D[Destination topic]
    P -- "original message,<br/>with the reason" --> E["Error topic<br/>(optional)"]
```

## Writing filters

Each `*.jq` file in the filters folder is one filter. All of them run on every message, in name order, and each result is written as its own message.

| The filter | What happens |
|---|---|
| Produces one or more results | Each one is written, with the key, properties and event time of the original message |
| Produces nothing, with `empty` or `select` | It is not interested in the message. This is not an error. A message that no filter wants is dropped and counted. |
| Calls `error`, makes a mistake such as `"a" - 1`, runs for too long or produces too much | It failed. None of its results are written, and it is not tried again. |
| Produces a result larger than Pulsar accepts | It also failed, but its other results are written. The limit is set in Pulsar, 5 MB by default, and includes the properties. |

One filter that selects messages and changes them, such as `requests.jq`:

```jq
# Only slow requests, with the time in seconds.
select(.type == "request" and .duration_ms > 1000)
| {service, path, duration_seconds: (.duration_ms / 1000)}
```

One that writes a message for each item, such as `items.jq`:

```jq
.service as $service
| .items[]?
| {service: $service, name, value}
```

One that refuses incomplete messages, such as `required.jq`:

```jq
if .service == null then error("service is missing") else empty end
```

- Filters are independent. A failure or a change of data in one does not affect the others.
- Numbers are read exactly, so large IDs do not change. Calculations with decimals have the usual precision of jq.
- Filters cannot read environment variables, files or modules, or other messages.
- An empty file is a valid filter that returns the message unchanged, as in jq.
- The file name without `.jq` identifies the filter in logs, metrics and the error topic.
- A filter change needs a restart. An invalid filter, or a folder without filters, stops the program at start and names the file or folder.
- The folder can be a mounted Kubernetes ConfigMap. Hidden files and other extensions are ignored.
- The time limit is checked between the steps of a filter. One very large step finishes first.
- A filter is stopped as soon as it produces more than `MAX_RESULTS` or `MAX_RESULTS_MB`, so an endless one such as `repeat(1)` cannot use up the memory. Data that a filter builds inside one result is not limited, except by the time limit. Several workers can each reach the limits at the same time.

**Do not build patterns from message content**, as in `test(.pattern)` or `test("^" + .name)`. The jq library keeps every different pattern in memory, with no limit, so memory use grows over time. Use fixed patterns such as `test("^example")`, and `startswith`, `contains` or `==` to compare with message content.

## Failures

A failure would happen again on every try, so failed messages are never retried. A message that is not valid JSON counts as failed for the whole parser; otherwise each filter fails on its own, and the results of the others are still written.

| `ERROR_TOPIC` | What happens to a failure |
|---|---|
| Set | The original message is written to the error topic, once for each filter that failed. |
| Not set | It is dropped, counted in its own metric and logged. |

A message in the error topic has the same content, key, properties and event time, plus:

| Property | Meaning |
|---|---|
| `parser-error-reason` | What went wrong, up to 1000 bytes. It can contain parts of the message. Missing if there was no room for it. |
| `parser-error-filter` | The filter that failed. Missing if the message is not valid JSON. |

If that is larger than Pulsar accepts, because the original is almost too large by itself, it is written without the reason. If it still does not fit, it is dropped, counted and logged as if there were no error topic.

Each failure is logged with the topic, message ID, filter and a reason. The logs never contain message content, so their reason is shorter than the one in the error topic. At most 100 failures are logged every 10 seconds, followed by how many were left out. The metrics count all of them.

## Running it

```bash
go run ./cmd/parser \
  --source-pulsar-url=pulsar+ssl://localhost:6651 --source-tls-cert-file=client.crt \
  --source-tls-key-file=client.key --source-tls-ca-file=ca.crt \
  --dest-pulsar-url=pulsar+ssl://localhost:6651 --dest-tls-cert-file=client.crt \
  --dest-tls-key-file=client.key --dest-tls-ca-file=ca.crt \
  --filters-dir=filters \
  --source-topics=persistent://public/default/example-input --source-subscription=example-parser \
  --dest-topic=persistent://public/default/example-output \
  --error-topic=persistent://public/default/example-errors
```

Every setting can also be an environment variable. The connections, logs and ports are described in the [README](../README.md#settings).

| Setting | Default | Meaning |
|---|---|---|
| `FILTERS_DIR` | required | Folder with the filters |
| `SOURCE_TOPICS` | required | Topics to read, separated by commas |
| `SOURCE_SUBSCRIPTION` | required | Subscription name. A new subscription starts with the oldest message. |
| `DEST_TOPIC` | required | Topic for the results |
| `ERROR_TOPIC` | none | Topic for messages that failed, on the same connection as `DEST_TOPIC` |
| `WORKERS` | `4` | Messages parsed at the same time |
| `FILTER_TIMEOUT` | `1s` | Longest time one filter may run on one message |
| `MAX_RESULTS` | `10000` | Most results one filter may produce for one message |
| `MAX_RESULTS_MB` | `50` | Largest size of all the results of one filter for one message, in MB |

Topics must be written in full, such as `persistent://tenant/namespace/topic`.

In Pulsar, the destination and error topics must have:

- **No size limit of their own** (`maxMessageSize` in the topic policies). The parser cannot see that limit. After one message above it, the same messages are delivered and written again and again, until the limit is removed and the parser is restarted.
- **Deduplication off**, which is the default. Otherwise Pulsar can take new results for repeated ones and discard them, so results could be lost without any error.

The parser refuses to start if `DEST_TOPIC` or `ERROR_TOPIC` is also one of `SOURCE_TOPICS` and both connections have the same address, because it would read its own output. A topic and one of its partitions count as the same. Two different names for the same Pulsar server are not recognised.

- **Several copies** can run at once with the same subscription, which is shared. Messages are therefore not kept in order.
- **Delivery is at least once.** A message is acknowledged when all its results, and any error message, are confirmed or, if they are too large, given up. Otherwise Pulsar delivers it again, and results that were already written are written twice.
- **Stopping:** on SIGTERM it finishes the messages in progress. This takes at most 27 seconds, and the deployment allows 40.
- **Closed connections:** if the Pulsar client closes a producer or consumer for good, for example because the topic was terminated, the parser logs the reason and stops with exit code 1. It is checked every 5 seconds. Nothing is lost, but it cannot work until the topic is fixed or the setting is changed.

## Metrics

Served on `/metrics`. The labels are only the build, names from the settings, filter names and the reasons.

| Metric | Labels | Meaning |
|---|---|---|
| `pipeline_build_info` | `version`, `commit`, `go_version` | Always 1. The labels tell which build is running. |
| `pipeline_messages_received_total` | `subscription` | Messages received |
| `pipeline_messages_acknowledged_total` | `subscription` | Messages finished, including the dropped ones |
| `pipeline_messages_dropped_total` | `subscription` | Messages with nothing to write: no filter wanted them, or they failed without an error topic, or nothing could be written because of its size |
| `pipeline_messages_redelivered_total` | `subscription` | Messages given back to Pulsar because a result could not be written |
| `pipeline_messages_in_progress` | `subscription` | Messages received and not finished yet |
| `pipeline_messages_written_total` | `topic` | Messages confirmed by Pulsar. With the error topic as the label, the messages sent there. |
| `pipeline_messages_failed_total` | `topic` | Messages that could not be written, including those too large for Pulsar |
| `pipeline_parser_message_duration_seconds` | none | Histogram of the time to parse a message with every filter, without writing the results |
| `pipeline_parser_invalid_messages_total` | none | Messages that are not valid JSON |
| `pipeline_parser_failures_dropped_total` | none | Failures dropped because there is no error topic, or because the message is too large for it. A message counts once for each filter that failed. |
| `pipeline_parser_filter_results_total` | `filter` | Results of each filter, including any that were too large to write |
| `pipeline_parser_filter_no_output_total` | `filter` | Messages a filter was not interested in |
| `pipeline_parser_filter_failures_total` | `filter`, `reason` | Messages a filter failed on. The reason is `error`, `timeout`, `limit` for too many results or too much data, or `too_large` for a result larger than Pulsar accepts. |
| `pipeline_parser_filter_duration_seconds` | `filter` | Histogram of the time a filter ran on a message |

The Go runtime, the process and the Pulsar client add their own metrics.
