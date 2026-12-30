# Builds any program of cmd/, for example with --build-arg PROGRAM=parser.
# Both images are pinned by digest, so a rebuild uses exactly the same ones.

FROM golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd cmd
COPY internal internal
ARG PROGRAM
ARG VERSION=dev
ARG COMMIT=unknown
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    test -n "$PROGRAM" || { echo "PROGRAM is missing"; exit 1; }; \
    telemetry=github.com/AfonsoRibeiro/realtime-observability/internal/telemetry; \
    CGO_ENABLED=0 go build -trimpath -buildvcs=false \
    -ldflags "-s -w -X $telemetry.version=$VERSION -X $telemetry.commit=$COMMIT" \
    -o /program "./cmd/$PROGRAM"

# Certificates of public CAs, time zones and nothing else: there is no shell.
FROM gcr.io/distroless/static-debian13@sha256:4c2cd1dee442c9a99924a378c7c126fac8fef14771579ef567c3f2bdd7a5122a
ARG VERSION=dev
ARG COMMIT=unknown
LABEL org.opencontainers.image.version=$VERSION org.opencontainers.image.revision=$COMMIT
# Any user can run it. This one is only the default: OpenShift chooses another.
COPY --from=build --chmod=0555 /program /program
USER 65532:65532
ENTRYPOINT ["/program"]
