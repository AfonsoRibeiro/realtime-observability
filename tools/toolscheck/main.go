// Toolscheck tells which tools for images and local deployments are missing or
// too old, and how to install them. It installs nothing.
package main

import (
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

type version [3]int

func (v version) String() string { return fmt.Sprintf("v%d.%d.%d", v[0], v[1], v[2]) }

type tool struct {
	name    string
	command []string
	minimum version
	install string
}

var tools = []tool{
	{"Docker", []string{"docker", "version", "--format", "{{.Server.Version}}"}, version{23, 0, 0},
		"see https://docs.docker.com/engine/install/ and check that your user can run \"docker version\""},
	{"Docker Buildx", []string{"docker", "buildx", "version"}, version{0, 10, 0},
		"see https://docs.docker.com/build/install-buildx/"},
	{"kind", []string{"kind", "version"}, version{0, 33, 0},
		"download it from https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0, check its checksum and put it in /usr/local/bin"},
	{"kubectl", []string{"kubectl", "version", "--client"}, version{1, 38, 0},
		"download https://dl.k8s.io/release/v1.38.0/bin/linux/amd64/kubectl, check its checksum and put it in /usr/local/bin"},
}

func main() {
	failed := false
	for _, t := range tools {
		message, ok := t.check()
		fmt.Println(message)
		failed = failed || !ok
	}
	if failed {
		os.Exit(1)
	}
}

func (t tool) check() (message string, ok bool) {
	problem := func(what string) (string, bool) {
		return fmt.Sprintf("PROBLEM  %s %s. Needed: %s or later.\n         To install: %s", t.name, what, t.minimum, t.install), false
	}
	path, err := exec.LookPath(t.command[0])
	if err != nil {
		return problem("is not installed")
	}
	output, err := exec.Command(path, t.command[1:]...).CombinedOutput()
	if err != nil {
		return problem(fmt.Sprintf("does not work (%s: %v: %s)", path, err, strings.TrimSpace(string(output))))
	}
	found, ok := parseVersion(string(output))
	if !ok {
		return problem(fmt.Sprintf("has an unknown version (%s: %s)", path, strings.TrimSpace(string(output))))
	}
	if slices.Compare(found[:], t.minimum[:]) < 0 {
		return problem(fmt.Sprintf("%s is too old (%s)", found, path))
	}
	return fmt.Sprintf("ok       %s %s (%s)", t.name, found, path), true
}

// parseVersion returns the first version in a text.
func parseVersion(text string) (v version, ok bool) {
	match := regexp.MustCompile(`(\d+)\.(\d+)\.(\d+)`).FindStringSubmatch(text)
	if match == nil {
		return v, false
	}
	for i := range v {
		v[i], _ = strconv.Atoi(match[i+1])
	}
	return v, true
}
