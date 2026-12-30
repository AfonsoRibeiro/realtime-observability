// Package telemetry provides what operators need to watch a program: logs,
// metrics, health checks and optional profiling.
package telemetry

import (
	"errors"
	"io"
	"log/slog"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
)

// Settings of the logs and the HTTP servers.
type Settings struct {
	LogLevel         slog.Level
	HTTPPort         *int
	ProfilingEnabled *bool
	ProfilingPort    *int
}

// Register adds the telemetry settings to a set.
func Register(set *config.Set) *Settings {
	s := &Settings{LogLevel: slog.LevelInfo}
	set.Var("log-level", "info", "lowest level to log: debug, info, warn or error", func(raw string) error {
		level, ok := map[string]slog.Level{
			"debug": slog.LevelDebug, "info": slog.LevelInfo, "warn": slog.LevelWarn, "error": slog.LevelError,
		}[strings.ToLower(raw)]
		if !ok {
			return errors.New("must be debug, info, warn or error")
		}
		s.LogLevel = level
		return nil
	})
	s.HTTPPort = set.Int("http-port", 7700, 1, 65535, "port of /metrics, /healthz and /readyz")
	s.ProfilingEnabled = set.Bool("profiling-enabled", false, "serve profiles on /debug/pprof/, only to the same machine or pod")
	s.ProfilingPort = set.Int("profiling-port", 6060, 1, 65535, "port of the profiles")
	return s
}

// NewLogger creates a logger that writes one JSON object per line.
func NewLogger(output io.Writer, level slog.Leveler) *slog.Logger {
	return slog.New(slog.NewJSONHandler(output, &slog.HandlerOptions{Level: level}))
}

// NewRegistry creates a metrics registry that already includes the build, the
// Go runtime and the process metrics.
func NewRegistry() *prometheus.Registry {
	registry := prometheus.NewRegistry()
	registry.MustRegister(
		newBuildInfo(),
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return registry
}
