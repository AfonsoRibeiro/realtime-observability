package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheck(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	for name, test := range map[string]struct {
		script string // empty if the tool is not installed
		ok     bool
		want   string
	}{
		"exact":   {"echo 'Client Version: v1.38.0'", true, "v1.38.0"},
		"newer":   {"echo 'tool v2.0.1 go1.27.5'", true, "v2.0.1"},
		"old":     {"echo v1.9.12", false, "v1.9.12 is too old"},
		"missing": {"", false, "is not installed"},
		"broken":  {"echo no access; exit 1", false, "no access"},
		"unknown": {"echo hello", false, "unknown version"},
	} {
		if test.script != "" {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+test.script+"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		message, ok := tool{"Example", []string{name}, version{1, 38, 0}, "read the guide"}.check()
		if ok != test.ok || !strings.Contains(message, test.want) {
			t.Errorf("%s: got %t, %s", name, ok, message)
		}
		if !ok && (!strings.Contains(message, "v1.38.0 or later") || !strings.Contains(message, "read the guide")) {
			t.Errorf("%s: it does not say what to do: %s", name, message)
		}
	}
}
