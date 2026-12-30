# Deployment decisions

- **Production** runs on OpenShift. **Local deployments** use kind. There is no local OpenShift.
- **Manifests** use Kustomize, through `kubectl apply -k` or `oc apply -k`: a common base and one overlay per environment. No Helm. This repository contains only generic overlays, such as the one for kind. Real environment overlays are kept outside it.
- **Traffic inside the cluster** is encrypted with mTLS by the platform. The programs do not implement it.
- **Connections to Pulsar** use client certificates, handled by the programs. Insecure connections are refused unless explicitly enabled for local use.
- **Certificates** are mounted at run time from secrets, never included in images. Local tests generate throwaway certificates.
- **Containers run as any user:** no root, no fixed user ID, no added privileges, and writes only to mounted volumes. The local overlay enforces the Kubernetes `restricted` Pod Security Standard and tests with an arbitrary user ID, because kind does not do this by default.

## Container images

One `Dockerfile` builds any program of `cmd/`. The image has the base, distroless static on Debian 13, and one file, `/program`. There is no shell or package manager in it.

```mermaid
flowchart LR
    C["cmd/ and internal/"] --> B["Go image:<br/>builds a static program"] --> I["Image:<br/>distroless static + /program"]
    I -- "exported to a file" --> T["Trivy:<br/>vulnerabilities and secrets"]
    I -- "exported to a file" --> K["Content check:<br/>every layer and setting"]
```

| Command | What it does |
|---|---|
| `make image` | Builds `realtime-observability/parser:dev`. Choose others with `PROGRAM=name VERSION=x.y.z`. |
| `make image-check` | Checks that image, with the same `PROGRAM` and `VERSION`, or any other with `IMAGE=name`. It publishes nothing. |
| `make test-image` | Runs the image against a real Pulsar with the limits of OpenShift, and tests that `image-check` refuses bad images. Only for the parser for now. |
| `make tools-check` | Tells which tools are missing or too old, and how to install them. It installs nothing. |

- **Version:** the first log line and the metric `pipeline_build_info` show the version and commit. The commit ends in `-dirty` if any file was changed or was not in git. Without `make image` they are `dev` and `unknown`.
- **User:** it works with any user ID and a read-only file system. The default is 65532.
- **Updates:** both images in the `Dockerfile` are pinned by digest. To update one, change its tag and digest there.

`image-check` runs every check, even after one fails, and refuses the image if:

| Check | Refused |
|---|---|
| Trivy | Any `HIGH` or `CRITICAL` vulnerability, with or without a fix, and any secret, also in the text inside the program |
| Files, in every layer, including those deleted later | Anything other than the base image and the program; keys, certificates other than the public CAs of the base, and `.env` files |
| Settings | Variables, labels or build steps that are not expected, or a user that is root |

It lists everything it finds in the image, for the manual check that a release also needs. **No scan finds every secret.** Trivy knows only the formats of common ones, and can miss a token or a password written in the code. Never put one there, and always do the manual check. The database of Trivy is updated when needed and kept in `~/.cache/realtime-observability`.

## Local deployment

One kind cluster runs on this computer and is shared by every plan. Each plan has its own Kubernetes namespace, topics and image tags, named after its branch: `plan/003-example` gives `plan-003`. Several plans can therefore run at once, each from its own worktree.

```mermaid
flowchart LR
    subgraph kind [kind cluster]
        subgraph services [namespace services]
            PU[(Pulsar)]
            PR[Prometheus]
        end
        subgraph a [namespace plan-003]
            P1[Parser]
        end
        subgraph b [namespace plan-NNN]
            P2[Parser]
        end
        P1 <-- "mTLS<br/>example/plan-003/..." --> PU
        P2 <-- "mTLS<br/>example/plan-NNN/..." --> PU
        PR -. metrics .-> P1 & P2
    end
```

| Command | What it does |
|---|---|
| `make cluster-up` | Creates the cluster with Pulsar and Prometheus. Does nothing if they are running. |
| `make local-up` | Runs `cluster-up`, builds the images of the plan, creates its topics and starts its programs. Run it again to apply any change. |
| `make local-test` | Tests that deployment: results, metrics, a filter change, a deleted pod and refused connections. Can run many times. |
| `make local-down` | Removes the namespace and topics of the plan only |
| `make cluster-down` | Removes the cluster, **with the deployments of every plan** |

- **Other plan names:** add `PLAN=plan-003` to any command, for example when the branch has another name.
- **Your Kubernetes settings** are never read or changed. The kubeconfig is `.local/kubeconfig`, in a folder that git ignores.
- **Certificates** are created by `cluster-up`, last one year and are kept as Secrets in the cluster. `local-up` copies the client certificate from there, so every worktree uses the same one. After a year, run `cluster-down` and `cluster-up`.
- **Messages are not kept** if the Pulsar pod is replaced or the computer restarts. Run `make local-up` again to create the topics.
- **Security:** every namespace enforces the `restricted` standard, and the programs run with user 1000660000. Pulsar accepts only clients with a certificate. Its ports without encryption answer only inside its own container.

The examples below use this shortcut:

```bash
alias k='kubectl --kubeconfig .local/kubeconfig -n plan-003'
```

| To | Do |
|---|---|
| Change a filter or setting | Edit the files in `deploy/overlays/local/programs/parser` and run `make local-up`. List a new filter file in its `kustomization.yaml`. |
| See the logs | `k logs deployment/parser` |
| See the metrics | Open `http://localhost:29090` and search, for example, `pipeline_messages_received_total{namespace="plan-003"}` |
| Send and read messages | Connect to `pulsar+ssl://localhost:26651` with the files in `.local/client` |

Filters and settings are in ConfigMaps whose names contain a hash of their content. A change gives a new name, so Kubernetes replaces the pods by itself. The new pod must be ready before the old one stops.

**Take a profile.** Set `PROFILING_ENABLED=true` in `settings.env` and run `make local-up`. Only the pod itself can reach the port, so forward it:

```bash
k port-forward deployment/parser 6060
go tool pprof http://localhost:6060/debug/pprof/heap
```

**Open a shell.** The images have none, so add a temporary container next to the program. It follows the `restricted` standard, shares the processes and network of the program, and sees its files in `/proc/1/root`:

```bash
k debug -it "$(k get pod -l app.kubernetes.io/name=parser -o name)" --image=busybox:1.37.0 --target=parser --profile=restricted -- sh
```

### Adding a program

| Add | With |
|---|---|
| `deploy/base/NAME` | Its Deployment and fixed settings, like the parser's. The label `app.kubernetes.io/part-of: realtime-observability` and a port named `metrics` are enough for Prometheus. |
| `deploy/overlays/local/programs/NAME` | Its settings, `topics.txt` and `kustomization.yaml`, with `plan-000` where the name of the plan goes |
| One line in `deploy/overlays/local/programs/kustomization.yaml` | The name of that folder |

A new shared service goes in `deploy/overlays/local/services`, and in `serviceNames` in `tools/local/main.go`. `cluster-up` then adds it to a cluster that is already running. This also applies the other files of that folder, so a change to Pulsar there replaces its pod and removes the messages of every plan.

## OpenShift overlay

It is kept outside this repository and uses `deploy/base/parser` as a resource. It provides:

| What | Details |
|---|---|
| Namespace | With the `restricted-v2` security context constraint, the default. Do not set a user ID: OpenShift chooses it. |
| Image | The registry and version, with `images` in Kustomize |
| Settings | Merged into the ConfigMap `parser-settings` with `behavior: merge`: the Pulsar addresses, topics and subscription, and any [other setting](parser.md#running-it) |
| Filters | The ConfigMap `parser-filters`, with `configMapGenerator`, so that a change restarts the parser |
| Certificates | The Secret `parser-certificates`, with `tls.crt`, `tls.key` and `ca.crt`. If the source and destination need different ones, mount a second Secret and change the `*_TLS_*` settings. |
| Passwords | None are needed now. A future one comes from a Secret as an environment variable, never from a ConfigMap. |
| Size | Copies, CPU and memory. Keep `terminationGracePeriodSeconds` above 27 seconds, the longest time the parser needs to stop. |
| Metrics | What the platform uses to find the port `metrics`, such as a `PodMonitor` |

The local files in `deploy/overlays/local/programs/parser` are a complete example.
