//go:build integration && image

package main

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The image runs as OpenShift would run it: with a user ID that is not in the
// image, no privileges and a file system that cannot be written.
func TestImageRuns(t *testing.T) {
	image := os.Getenv("IMAGE")
	if image == "" {
		t.Fatal("IMAGE is not set: use make test-image")
	}
	var build struct{ Version, Commit string }
	labels := `{"version":{{json (index .Config.Labels "org.opencontainers.image.version")}},` +
		`"commit":{{json (index .Config.Labels "org.opencontainers.image.revision")}}}`
	output, err := exec.Command("docker", "image", "inspect", "--format", labels, image).Output()
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(output, &build); err != nil {
		t.Fatal(err)
	}

	p := newTestPulsar(t)
	container := fmt.Sprintf("parser-image-test-%d", os.Getpid())
	p.command = func(env []string) *exec.Cmd {
		// The network of this computer, because Pulsar answers on localhost.
		args := []string{"run", "--rm", "--name", container, "--network", "host", "--user", "1234567890:0",
			"--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges"}
		for _, setting := range env {
			args = append(args, "--env", setting)
			if _, path, _ := strings.Cut(setting, "="); filepath.IsAbs(path) {
				makeReadable(t, path)
				args = append(args, "--volume", path+":"+path+":ro")
			}
		}
		return exec.Command("docker", append(args, image)...)
	}
	// Killing the docker command, as other tests do, would leave the container.
	t.Cleanup(func() { exec.Command("docker", "rm", "--force", container).Run() })

	p.publish(t, payloads(`{"id":1}`)...)
	run := p.start(t, map[string]string{"id": ".id"})
	if got := string(next(t, p.read(t, p.output)).Payload()); got != "1" {
		t.Errorf("got result %s, want 1", got)
	}
	p.expectBacklog(t, 0)

	if want := fmt.Sprintf(`"build":{"version":%q,"commit":%q,`, build.Version, build.Commit); !strings.Contains(run.logs.String(), want) {
		t.Errorf("missing in the logs: %s", want)
	}
	metrics := run.metrics(t)
	for _, want := range []string{
		fmt.Sprintf("pipeline_build_info{commit=%q,", build.Commit), fmt.Sprintf(",version=%q} 1\n", build.Version),
	} {
		if !strings.Contains(metrics, want) {
			t.Errorf("missing metric %s", want)
		}
	}
	run.stop(t)
}

// makeReadable lets the user of the container read the throwaway files of a test.
func makeReadable(t *testing.T, path string) {
	t.Helper()
	err := filepath.WalkDir(path, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		return os.Chmod(name, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}
