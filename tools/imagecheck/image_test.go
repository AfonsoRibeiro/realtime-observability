//go:build image

package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Real images with something that must not be published are refused. What is
// added is generated here and thrown away.
func TestImageWithProblemsIsRefused(t *testing.T) {
	image := os.Getenv("IMAGE")
	if image == "" {
		t.Fatal("IMAGE is not set: use make test-image")
	}
	const dockerfile = "../../Dockerfile"
	if err := run(image, "parser", dockerfile); err != nil {
		t.Errorf("the image without changes was refused: %v", err)
	}
	for name, test := range map[string]struct {
		file    string
		content []byte
		want    string
	}{
		"key":         {"data", fakePEM("PRIVATE KEY"), "data has a private key"},
		"certificate": {"data", fakePEM("CERTIFICATE"), "data has a certificate"},
		"env":         {".env", []byte("EXAMPLE=1\n"), ".env has the name of a confidential file"},
		"unexpected":  {"notes.txt", []byte("example\n"), "notes.txt is not expected"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, test.file), test.content, 0o600); err != nil {
				t.Fatal(err)
			}
			source := fmt.Sprintf("FROM %s\nCOPY %s /%s\n", image, test.file, test.file)
			if err := os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte(source), 0o600); err != nil {
				t.Fatal(err)
			}
			bad := fmt.Sprintf("imagecheck-test-%s:%d", name, os.Getpid())
			t.Cleanup(func() { exec.Command("docker", "rmi", "--force", bad).Run() })
			if err := docker("build", "--quiet", "--provenance=false", "--tag", bad, dir); err != nil {
				t.Fatal(err)
			}
			if err := run(bad, "parser", dockerfile); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("got %v, want %q", err, test.want)
			}
		})
	}
}
