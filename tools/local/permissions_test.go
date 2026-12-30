package main

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The commands that up runs, for a cluster that accepts everything.
const (
	fakeKind = `#!/bin/sh
[ "$1 $2" != "get clusters" ] || echo realtime-observability
`
	fakeKubectl = `#!/bin/sh
case "$*" in
*"get secret"*) echo '{"data":{"ca.crt":"eA==","tls.crt":"eA==","tls.key":"eA=="}}' ;;
*curl*) echo 204 ;;
esac
`
)

func TestPrivateFiles(t *testing.T) {
	bin := t.TempDir()
	for name, script := range map[string]string{"kind": fakeKind, "kubectl": fakeKubectl} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	l := local{t.TempDir(), "plan-998"}
	if err := os.CopyFS(filepath.Join(l.root, "deploy"), os.DirFS("../../deploy")); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(l.root, stateDir)
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	copyServices := func() error { _, err := l.copyFiles("services"); return err } // the first step of a new cluster
	for i, command := range []func() error{copyServices, l.up} {
		// As an older version left it.
		if err := os.Chmod(state, 0o775); err != nil {
			t.Fatal(err)
		}
		if err := command(); err != nil {
			t.Fatalf("command %d: %v", i, err)
		}
		if info, err := os.Stat(state); err != nil {
			t.Fatal(err)
		} else if info.Mode().Perm() != 0o700 {
			t.Errorf("command %d: %s must be open only to its owner, got %v", i, stateDir, info.Mode())
		}
	}

	keys := 0
	err := filepath.WalkDir(state, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		if _, err := os.Stat(strings.Replace(name, state, l.root, 1)); err == nil {
			return nil // a copy of a file that is in git, so not a secret
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if entry.Name() == "tls.key" {
			keys++
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("%s must be readable only by its owner, got %v", name, info.Mode())
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if keys < 2 {
		t.Errorf("got %d keys, want the one of the client and a copy for each program", keys)
	}
}
