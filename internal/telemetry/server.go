package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Server answers /metrics, /healthz and /readyz. Profiles, when enabled, are
// served by a second listener that only the same machine or pod can reach.
type Server struct {
	logger    *slog.Logger
	main      listener
	profiling *listener

	mu     sync.Mutex
	checks []readinessCheck
}

type listener struct {
	address string // where to listen, then the real address once started
	server  *http.Server
}

type readinessCheck struct {
	name  string
	check func() error
}

// NewServer prepares the servers without starting them.
func NewServer(settings *Settings, logger *slog.Logger, registry *prometheus.Registry) *Server {
	s := &Server{logger: logger}

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{Registry: registry}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /readyz", s.readyz)
	s.main = newListener("", *settings.HTTPPort, mux)

	if *settings.ProfilingEnabled {
		mux := http.NewServeMux()
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		profiling := newListener("127.0.0.1", *settings.ProfilingPort, mux)
		s.profiling = &profiling
	}
	return s
}

func newListener(host string, port int, handler http.Handler) listener {
	return listener{
		address: net.JoinHostPort(host, strconv.Itoa(port)),
		server:  &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second},
	}
}

// AddReadinessCheck adds something that must work for the program to be ready.
// The check must answer quickly: it runs on every request to /readyz. Until the
// first check is added the program is not ready.
func (s *Server) AddReadinessCheck(name string, check func() error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks = append(s.checks, readinessCheck{name, check})
}

func (s *Server) readyz(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	checks := s.checks[:len(s.checks):len(s.checks)]
	s.mu.Unlock()

	var problems []string
	if len(checks) == 0 {
		problems = append(problems, "still starting")
	}
	for _, c := range checks {
		if err := c.check(); err != nil {
			problems = append(problems, c.name+": "+err.Error())
		}
	}
	if len(problems) > 0 {
		http.Error(w, "not ready\n"+strings.Join(problems, "\n"), http.StatusServiceUnavailable)
		return
	}
	fmt.Fprintln(w, "ready")
}

// Start begins listening. It fails at once if a port cannot be used.
func (s *Server) Start() error {
	if err := s.start(&s.main); err != nil {
		return fmt.Errorf("start HTTP server: %w", err)
	}
	if s.profiling != nil {
		if err := s.start(s.profiling); err != nil {
			s.main.server.Close()
			return fmt.Errorf("start profiling server: %w", err)
		}
		s.logger.Warn("profiling is enabled", "address", s.profiling.address)
	}
	return nil
}

func (s *Server) start(l *listener) error {
	socket, err := net.Listen("tcp", l.address)
	if err != nil {
		return err
	}
	l.address = socket.Addr().String()
	go func() {
		if err := l.server.Serve(socket); !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error("HTTP server stopped", "address", l.address, "error", err)
		}
	}()
	return nil
}

// Address returns where the main server is listening, once started.
func (s *Server) Address() string { return s.main.address }

// Shutdown stops the servers, letting requests in progress finish until the
// context ends.
func (s *Server) Shutdown(ctx context.Context) error {
	err := s.main.server.Shutdown(ctx)
	if s.profiling != nil {
		err = errors.Join(err, s.profiling.server.Shutdown(ctx))
	}
	return err
}
