//go:build image

package main

import (
	"crypto/rand"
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
	// Looks like an access key, but is not one and is different in every run.
	accessKey := "AKIA" + rand.Text()[:16]
	for name, test := range map[string]struct {
		file    string
		content []byte
		want    string
	}{
		"key":           {"data", fakePEM("PRIVATE KEY"), "data has a private key"},
		"certificate":   {"data", fakePEM("CERTIFICATE"), "data has a certificate"},
		"env":           {".env", []byte("EXAMPLE=1\n"), ".env has the name of a confidential file"},
		"unexpected":    {"notes.txt", []byte("example\n"), "notes.txt is not expected"},
		"trivy-secret":  {"notes.txt", []byte("aws_access_key_id = " + accessKey + "\n"), "Trivy found a secret\n"},
		"trivy-program": {"program", []byte("\x7fELF\x00\x01" + accessKey + "\x00\x01"), "Trivy found a secret inside the program\n"},
		"trivy-package": {"node_modules/lodash/package.json", []byte(`{"name":"lodash","version":"4.17.4"}`),
			"Trivy found a vulnerability\n"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, test.file)), 0o700); err != nil {
				t.Fatal(err)
			}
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
