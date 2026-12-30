GO ?= go
# The gofmt of the Go version in go.mod, not the one installed on the machine.
GOFMT = $(shell $(GO) env GOROOT)/bin/gofmt

# The program to work with, one of those in cmd/, and the version to give it.
PROGRAM ?= parser
VERSION ?= dev
# The commit of the files, with "-dirty" if any of them changed or is not in git.
COMMIT = $(shell git rev-parse HEAD)$(if $(shell git status --porcelain --untracked-files=normal),-dirty)
IMAGE ?= realtime-observability/$(PROGRAM):$(VERSION)

.PHONY: test fmt-check vet test-unit test-integration image image-check test-image tools-check \
	cluster-up cluster-down local-up local-test local-down

# Runs everything. "make -j test" runs the parts at the same time.
test: fmt-check vet test-unit test-integration

fmt-check:
	@unformatted=$$($(GOFMT) -l .) || exit 1; \
	if [ -n "$$unformatted" ]; then echo "Not formatted, run go fmt ./...:"; echo "$$unformatted"; exit 1; fi

vet:
	$(GO) vet ./...
	$(GO) vet -tags integration ./...
	$(GO) vet -tags integration,image ./...
	$(GO) vet -tags local ./...

test-unit:
	$(GO) test -race -timeout 2m ./...

# Needs Docker. PULSAR_VERSION=x.y.z tests with another version of Pulsar.
test-integration:
	$(GO) test -race -count=1 -timeout 5m -tags integration -run '^TestIntegration' ./...

# Builds the image of one program: make image PROGRAM=parser VERSION=x.y.z
image:
	docker build --platform linux/amd64 --provenance=false --sbom=false --build-arg PROGRAM=$(PROGRAM) \
		--build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) -t $(IMAGE) .

# Scans that image with Trivy and checks everything in it.
image-check:
	$(GO) run ./tools/imagecheck -program=$(PROGRAM) $(IMAGE)

# Runs the image as OpenShift would, and checks that image-check finds problems.
test-image: image
	IMAGE=$(IMAGE) $(GO) test -count=1 -timeout 5m -tags integration,image -run '^TestImage' ./cmd/$(PROGRAM) ./tools/imagecheck

# Checks that the tools for images and local deployments are installed.
tools-check:
	$(GO) run ./tools/toolscheck

# The plan to deploy locally, such as plan-003, taken from the name of the branch.
PLAN ?= $(shell git branch --show-current | sed -nE 's|^plan/([0-9]+)-.*|plan-\1|p')
# The programs of the local deployment: one folder each.
LOCAL_PROGRAMS = $(notdir $(patsubst %/kustomization.yaml,%,$(wildcard deploy/overlays/local/programs/*/kustomization.yaml)))

# Creates the kind cluster that all plans share, with Pulsar and Prometheus. It
# does nothing if they are running. It never uses your other Kubernetes settings.
cluster-up: tools-check
	$(GO) run ./tools/local cluster-up

# Removes that cluster, with the deployments of EVERY plan.
cluster-down:
	$(GO) run ./tools/local cluster-down

# Runs the programs of one plan in the cluster. Run it again to apply changes.
local-up: cluster-up
	@for program in $(LOCAL_PROGRAMS); do $(MAKE) image PROGRAM=$$program VERSION=$(PLAN) || exit 1; done
	$(GO) run ./tools/local -plan=$(PLAN) up

# Tests that deployment. It needs local-up first, and can run many times.
local-test:
	PLAN=$(PLAN) $(GO) test -count=1 -v -timeout 10m -tags local -run '^TestLocal' ./tools/local

# Removes the programs and topics of that plan only.
local-down:
	$(GO) run ./tools/local -plan=$(PLAN) down
