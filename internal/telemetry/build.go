package telemetry

import (
	"log/slog"
	"runtime"

	"github.com/prometheus/client_golang/prometheus"
)

// Set when an image is built, with -ldflags "-X ...". See the Dockerfile.
var (
	version = "dev"
	commit  = "unknown"
)

// Build describes the running program, for its first log line.
func Build() slog.Attr {
	return slog.Group("build", "version", version, "commit", commit, "go_version", runtime.Version())
}

// newBuildInfo is a metric that is always 1. The information is in its labels.
func newBuildInfo() prometheus.Collector {
	info := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        "pipeline_build_info",
		Help:        "Always 1. The labels tell which build of the program is running.",
		ConstLabels: prometheus.Labels{"version": version, "commit": commit, "go_version": runtime.Version()},
	})
	info.Set(1)
	return info
}
