package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The commit that "make image" gives to an image ends in -dirty when the files
// are not exactly those of the commit, including files that are not in git.
func TestCommitOfTheImage(t *testing.T) {
	makefile, err := os.ReadFile("../../Makefile")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, content string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	run := func(name string, args ...string) string {
		cmd := exec.Command(name, args...)
		cmd.Dir = dir
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s %v: %v\n%s", name, args, err, output)
		}
		return strings.TrimSpace(string(output))
	}
	write("Makefile", string(makefile))
	run("git", "init", "--quiet")
	run("git", "add", ".")
	run("git", "-c", "user.name=test", "-c", "user.email=test@example.com", "commit", "--quiet", "--message=test")
	commit := run("git", "rev-parse", "HEAD")

	expect := func(when, want string) {
		t.Helper()
		if got := run("make", "--dry-run", "image"); !strings.Contains(got, "COMMIT="+want+" ") {
			t.Errorf("%s: want the commit %s in:\n%s", when, want, got)
		}
	}
	expect("no changes", commit)
	write("new.go", "package new\n")
	expect("a file that is not in git", commit+"-dirty")
	if err := os.Remove(filepath.Join(dir, "new.go")); err != nil {
		t.Fatal(err)
	}
	write("Makefile", string(makefile)+"\n")
	expect("a changed file", commit+"-dirty")
}
