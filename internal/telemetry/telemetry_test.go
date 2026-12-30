package telemetry

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"strings"
	"testing"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
)

func load(t *testing.T, args ...string) (*Settings, error) {
	t.Helper()
	set := config.New("test")
	settings := Register(set)
	return settings, set.Load(args, func(string) (string, bool) { return "", false }, io.Discard)
}

func TestSettings(t *testing.T) {
	t.Parallel()
	s, err := load(t)
	if err != nil {
		t.Fatal(err)
	}
	if s.LogLevel != slog.LevelInfo || *s.HTTPPort != 7700 || *s.ProfilingEnabled {
		t.Errorf("unexpected defaults: %v %d %t", s.LogLevel, *s.HTTPPort, *s.ProfilingEnabled)
	}
	if s, err = load(t, "--log-level=WARN"); err != nil || s.LogLevel != slog.LevelWarn {
		t.Errorf("got %v, %v", s.LogLevel, err)
	}
	if _, err = load(t, "--log-level=loud"); err == nil {
		t.Error("an unknown level was accepted")
	}
}

func TestLogger(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	logger := NewLogger(&out, slog.LevelWarn)
	logger.Info("hidden")
	logger.Warn("shown", "count", 2)
	var line map[string]any
	if err := json.Unmarshal(out.Bytes(), &line); err != nil {
		t.Fatalf("not one JSON object: %v\n%s", err, out.String())
	}
	if line["msg"] != "shown" || line["level"] != "WARN" || line["count"] != 2.0 {
		t.Errorf("got %v", line)
	}
}

// startServer uses ports chosen by the system.
func startServer(t *testing.T, profiling bool) *Server {
	t.Helper()
	port := 0
	settings := &Settings{HTTPPort: &port, ProfilingEnabled: &profiling, ProfilingPort: &port}
	s := NewServer(settings, slog.New(slog.DiscardHandler), NewRegistry())
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Shutdown(t.Context()) })
	return s
}

func get(t *testing.T, address, path string) (int, string) {
	t.Helper()
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.Get("http://127.0.0.1:" + port + path)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, string(body)
}

func TestEndpoints(t *testing.T) {
	t.Parallel()
	s := startServer(t, false)
	if code, body := get(t, s.Address(), "/healthz"); code != 200 {
		t.Errorf("/healthz: %d %s", code, body)
	}
	if code, body := get(t, s.Address(), "/metrics"); code != 200 || !strings.Contains(body, "go_goroutines") {
		t.Errorf("/metrics: %d %s", code, body)
	}
}

func TestBuild(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	NewLogger(&out, slog.LevelInfo).Info("starting", Build())
	want := `"build":{"version":"dev","commit":"unknown","go_version":"` + runtime.Version() + `"}`
	if !strings.Contains(out.String(), want) {
		t.Errorf("got %s, want %s", out.String(), want)
	}
	_, metrics := get(t, startServer(t, false).Address(), "/metrics")
	want = `pipeline_build_info{commit="unknown",go_version="` + runtime.Version() + `",version="dev"} 1`
	if !strings.Contains(metrics, "\n"+want+"\n") {
		t.Errorf("missing metric %s", want)
	}
}

func TestReadiness(t *testing.T) {
	t.Parallel()
	s := startServer(t, false)
	expect := func(wantCode int, wantBody string) {
		t.Helper()
		if code, body := get(t, s.Address(), "/readyz"); code != wantCode || !strings.Contains(body, wantBody) {
			t.Errorf("got %d %q, want %d %q", code, body, wantCode, wantBody)
		}
	}
	expect(503, "still starting")
	s.AddReadinessCheck("first", func() error { return nil })
	expect(200, "ready")
	s.AddReadinessCheck("second", func() error { return errors.New("not connected") })
	expect(503, "second: not connected")
	if code, _ := get(t, s.Address(), "/healthz"); code != 200 {
		t.Error("a program that is not ready must still be healthy")
	}
}

func TestProfilingIsOffByDefaultAndLocal(t *testing.T) {
	t.Parallel()
	off := startServer(t, false)
	if off.profiling != nil {
		t.Error("profiling is served while disabled")
	}
	on := startServer(t, true)
	for _, s := range []*Server{off, on} {
		if code, _ := get(t, s.Address(), "/debug/pprof/"); code != 404 {
			t.Errorf("the main server answered a profile request with %d", code)
		}
	}
	host, _, err := net.SplitHostPort(on.profiling.address)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		t.Errorf("profiling listens on %q", on.profiling.address)
	}
	if code, body := get(t, on.profiling.address, "/debug/pprof/"); code != 200 || !strings.Contains(body, "goroutine") {
		t.Errorf("profiles: %d %s", code, body)
	}
}

func TestStartFailsWhenPortIsTaken(t *testing.T) {
	t.Parallel()
	socket, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	port, off := socket.Addr().(*net.TCPAddr).Port, false
	s := NewServer(&Settings{HTTPPort: &port, ProfilingEnabled: &off, ProfilingPort: &port},
		slog.New(slog.DiscardHandler), NewRegistry())
	if err := s.Start(); err == nil {
		t.Error("expected an error")
	}
}
