# Realtime Observability

Tools for aggregating, parsing and monitoring event streams in real time.

Development follows [docs/development-workflow.md](docs/development-workflow.md).
Architecture decisions are in [docs/architecture.md](docs/architecture.md).
Deployment decisions are in [docs/deployment.md](docs/deployment.md).

## Programs

| Program | Purpose |
|---|---|
| [parser](docs/parser.md) | Transforms JSON messages using jq filters |

The aggregator, monitors and indexer do not exist yet.

## Packages

These are the packages the programs share.

| Package | Purpose |
|---|---|
| `internal/config` | Reads settings from flags and environment variables, and hides secrets |
| `internal/telemetry` | JSON logs, metrics, health checks and optional profiling |
| `internal/pulsarx` | Pulsar connections with client certificates, and message handling that does not lose messages |
| `internal/jq` | Loads, checks and runs jq filters |

### Settings

Every setting is a flag or an environment variable: `--source-tls-cert-file` is the same as `SOURCE_TLS_CERT_FILE`. The flag wins, then the variable, then the default. An empty variable counts as not set. A missing or invalid setting stops the program at start, and `--help` lists them all.

Each connection has its own settings, starting with `SOURCE_` or `DEST_`:

| Setting | Meaning |
|---|---|
| `SOURCE_PULSAR_URL` | Address, such as `pulsar+ssl://host:6651`. Required. |
| `SOURCE_TLS_CERT_FILE`, `SOURCE_TLS_KEY_FILE` | Client certificate and private key, in PEM format |
| `SOURCE_TLS_CA_FILE` | Trusted CA certificates, in PEM format |
| `SOURCE_ALLOW_INSECURE` | Accepts unencrypted addresses and unverified certificates. For local use only. |

The three files are required unless insecure connections are allowed. They are read again for every new connection, so renewed certificates need no restart.

| Setting | Default | Meaning |
|---|---|---|
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `HTTP_PORT` | `7700` | Port of `/metrics`, `/healthz` (running) and `/readyz` (connected to Pulsar) |
| `PROFILING_ENABLED` | `false` | Serves `/debug/pprof/`, only to the same machine or pod |
| `PROFILING_PORT` | `6060` | Port of the profiles |

### Topics

Every topic, for consumers and producers, must be written in full, with its tenant and namespace:

- `persistent://tenant/namespace/topic`
- `non-persistent://tenant/namespace/topic`

Anything else, such as the short name `topic`, is refused with an error before anything is sent to Pulsar. `pulsarx.CheckTopic` makes the same check, so a program can use it on its settings when it starts.

### Messages

A received message cannot be acknowledged directly. It is given to one of these, exactly once:

- `Write` sends one or more outputs, for one or more inputs. The inputs are acknowledged when Pulsar has confirmed every output, and delivered again if any output fails. An output larger than Pulsar accepts would fail every time, so it can say with `TooLarge` what to write instead, or nothing.
- `Drop` discards the input on purpose, and counts it. An input that produces no outputs is dropped.

`Shutdown` stops receiving, waits for the messages in progress within a time limit, and closes the connections within a second time limit. The program must be allowed to run for the sum of both after it is told to stop. Messages that did not finish are delivered again.

Delivery is at least once: a failure can produce duplicates, but does not lose messages.

The Pulsar client sometimes closes a consumer or producer for good, for example because its topic was terminated or deleted. `Client.Closed` then tells the program, which should stop, and `Ready` returns the reason. Producers are checked every 5 seconds, even if nothing is being written.

One failed output can bring back more inputs than its own:

| Case | Delivered again |
|---|---|
| Exclusive or failover subscription | Every input that is not acknowledged yet, including those still in progress |
| Inputs published as one batch, with any subscription type | The whole batch, including inputs already acknowledged or dropped. The metrics count them again. |

An input that always fails repeats its whole batch every time. A program that keeps inputs in memory, for example to add them up, must expect to receive the same input more than once.

## Tests

The tests need Docker, Make, Go 1.21 or later, which downloads the exact version in `go.mod` by itself, and a C compiler such as `gcc`, which the Go race detector requires.

| Command | What it runs |
|---|---|
| `make test` | Everything below. `make -j test` is faster. |
| `make fmt-check`, `make vet` | Formatting and static checks |
| `make test-unit` | Unit tests, with the race detector |
| `make test-integration` | Tests against a real Pulsar in Docker, with certificates generated during the test |

`make test-image` is separate, because it builds images and downloads the vulnerability database of Trivy. See [container images](docs/deployment.md#container-images).

`make local-up` runs everything in a Kubernetes cluster on this computer, and `make local-test` tests it. See [local deployment](docs/deployment.md#local-deployment).

`make test-integration PULSAR_VERSION=x.y.z` tests with another version of Pulsar.
