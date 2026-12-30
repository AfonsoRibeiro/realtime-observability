# Deployment decisions

- **Production** runs on OpenShift. **Local deployments** use kind. There is no local OpenShift.
- **Manifests** use Kustomize, through `kubectl apply -k` or `oc apply -k`: a common base and one overlay per environment. No Helm. This repository contains only generic overlays, such as the one for kind. Real environment overlays are kept outside it.
- **Traffic inside the cluster** is encrypted with mTLS by the platform. The programs do not implement it.
- **Connections to Pulsar** use client certificates, handled by the programs. Insecure connections are refused unless explicitly enabled for local use.
- **Certificates** are mounted at run time from secrets, never included in images. Local tests generate throwaway certificates.
- **Containers run as any user:** no root, no fixed user ID, no added privileges, and writes only to mounted volumes. The kind overlay enforces the Kubernetes `restricted` Pod Security Standard and tests with an arbitrary user ID, because kind does not do this by default.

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
