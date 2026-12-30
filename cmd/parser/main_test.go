package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AfonsoRibeiro/realtime-observability/internal/pulsartest"
)

// TestStartFailures runs this test binary again as the real program.
func TestStartFailures(t *testing.T) {
	if os.Getenv("PARSER_TEST_CHILD") == "1" {
		os.Args = os.Args[:1]
		main()
		os.Exit(0)
	}
	t.Parallel()
	const topic = "persistent://example/tests/topic"
	empty, broken := t.TempDir(), t.TempDir()
	pulsartest.WriteFile(t, filepath.Join(broken, "good.jq"), []byte("."))
	pulsartest.WriteFile(t, filepath.Join(broken, "broken.jq"), []byte(".a | ("))

	for _, tt := range []struct {
		name string
		env  []string
		code int
		want []string
	}{
		{"invalid filter", []string{"FILTERS_DIR=" + broken}, 1, []string{"broken.jq"}},
		{"empty folder", []string{"FILTERS_DIR=" + empty}, 1, []string{empty}},
		{"reads its own output", []string{"FILTERS_DIR=" + empty, "DEST_TOPIC=" + topic}, 1, []string{"DEST_TOPIC", topic, "SOURCE_TOPICS"}},
		{"short topics", []string{"FILTERS_DIR=" + empty, "SOURCE_TOPICS=" + topic + ",short-in", "DEST_TOPIC=short-out", "ERROR_TOPIC=short-error"},
			2, []string{"SOURCE_TOPICS", "short-in", "DEST_TOPIC", "short-out", "ERROR_TOPIC", "short-error"}},
		{"nothing set", []string{"SOURCE_TOPICS=", "DEST_TOPIC=", "SOURCE_SUBSCRIPTION="}, 2,
			[]string{"FILTERS_DIR", "SOURCE_TOPICS", "DEST_TOPIC", "SOURCE_SUBSCRIPTION"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command(os.Args[0], "-test.run=^TestStartFailures$")
			cmd.Env = append([]string{
				"PARSER_TEST_CHILD=1", "SOURCE_PULSAR_URL=pulsar://localhost:1", "SOURCE_ALLOW_INSECURE=true",
				"DEST_PULSAR_URL=pulsar://localhost:1", "DEST_ALLOW_INSECURE=true",
				"SOURCE_TOPICS=" + topic, "DEST_TOPIC=" + topic + "-out", "SOURCE_SUBSCRIPTION=example",
			}, tt.env...)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != tt.code {
				t.Errorf("got %v, want exit code %d", err, tt.code)
			}
			for _, want := range tt.want {
				if !strings.Contains(string(out), want) {
					t.Errorf("missing %q in:\n%s", want, out)
				}
			}
		})
	}
}
