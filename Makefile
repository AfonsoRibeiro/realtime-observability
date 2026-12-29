GO ?= go
# The gofmt of the Go version in go.mod, not the one installed on the machine.
GOFMT = $(shell $(GO) env GOROOT)/bin/gofmt

.PHONY: test fmt-check vet test-unit test-integration

# Runs everything. "make -j test" runs the parts at the same time.
test: fmt-check vet test-unit test-integration

fmt-check:
	@unformatted=$$($(GOFMT) -l .) || exit 1; \
	if [ -n "$$unformatted" ]; then echo "Not formatted, run go fmt ./...:"; echo "$$unformatted"; exit 1; fi

vet:
	$(GO) vet ./...
	$(GO) vet -tags integration ./...

test-unit:
	$(GO) test -race -timeout 2m ./...

# Needs Docker. PULSAR_VERSION=x.y.z tests with another version of Pulsar.
test-integration:
	$(GO) test -race -count=1 -timeout 5m -tags integration -run '^TestIntegration' ./...
