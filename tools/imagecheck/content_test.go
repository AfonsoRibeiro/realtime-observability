package main

import (
	"archive/tar"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type entry struct {
	name string
	mode int64
	body []byte
}

// content is an image for the tests, before it is written to a file.
type content struct {
	config  map[string]any
	history []string
	layers  [][]entry
}

func pack(t *testing.T, entries []entry) []byte {
	t.Helper()
	var out bytes.Buffer
	writer := tar.NewWriter(&out)
	for _, e := range entries {
		if err := writer.WriteHeader(&tar.Header{Name: e.name, Mode: e.mode, Size: int64(len(e.body)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write(e.body); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func toJSON(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// save writes the image as "docker save" does.
func (c content) save(t *testing.T) string {
	t.Helper()
	var entries []entry
	var names []string
	var history []map[string]string
	for i, layer := range c.layers {
		names = append(names, "layer"+string(rune('0'+i)))
		entries = append(entries, entry{names[i], 0o644, pack(t, layer)})
	}
	for _, step := range c.history {
		history = append(history, map[string]string{"created_by": step})
	}
	entries = append(entries,
		entry{"config", 0o644, toJSON(t, map[string]any{
			"config": c.config, "history": history, "rootfs": map[string]any{"diff_ids": names},
		})},
		entry{"manifest.json", 0o644, toJSON(t, []map[string]any{{"Config": "config", "Layers": names}})})
	name := filepath.Join(t.TempDir(), "image.tar")
	if err := os.WriteFile(name, pack(t, entries), 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

// fakePEM is never a real key or certificate.
func fakePEM(kind string) []byte {
	body := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("not real ", 20)))
	return []byte("-----BEGIN " + kind + "-----\n" + body + "\n-----END " + kind + "-----\n")
}

func TestCheckContent(t *testing.T) {
	t.Parallel()
	// This test is itself a Go program, so it is the one in the image.
	const testPath = "tools/imagecheck.test"
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	binary, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	baseLayer := []entry{{"./" + publicCAs, 0o444, fakePEM("CERTIFICATE")}}
	base := content{
		config: map[string]any{"Env": []string{"PATH=/bin"}}, history: []string{"base"}, layers: [][]entry{baseLayer},
	}.save(t)

	for name, test := range map[string]struct {
		change func(*content)
		want   string
	}{
		"good":        {func(*content) {}, ""},
		"key":         {func(c *content) { c.add(entry{"data", 0o644, fakePEM("PRIVATE KEY")}) }, "data has a private key"},
		"certificate": {func(c *content) { c.add(entry{"data", 0o644, fakePEM("CERTIFICATE")}) }, "data has a certificate"},
		"public CAs replaced": {func(c *content) { c.add(entry{publicCAs, 0o644, fakePEM("CERTIFICATE")}) },
			"ca-certificates.crt has a certificate"},
		"env file":        {func(c *content) { c.add(entry{"app/.env", 0o644, nil}) }, "app/.env has the name of a confidential file"},
		"unexpected file": {func(c *content) { c.add(entry{"notes.txt", 0o644, nil}) }, "notes.txt is not expected"},
		"deleted key": {func(c *content) {
			c.add(entry{"data", 0o644, fakePEM("EC PRIVATE KEY")})
			c.add(entry{".wh.data", 0, nil})
		}, "layer 3: data has a private key"},
		"not a program": {func(c *content) { c.layers[1][0].body = []byte("text") }, "is not a Go program"},
		"other program": {func(*content) {}, "instead of cmd/other"},
		"no program":    {func(c *content) { c.layers[1] = nil }, "the program is missing"},
		"mode":          {func(c *content) { c.layers[1][0].mode = 0o4755 }, "mode 4755"},
		"variable":      {func(c *content) { c.config["Env"] = []string{"PATH=/bin", "TOKEN=x"} }, "variable TOKEN=x"},
		"label":         {func(c *content) { c.config["Labels"] = map[string]string{"owner": "x"} }, "label owner"},
		"step":          {func(c *content) { c.history = append(c.history, "ARG TOKEN=x") }, `"ARG TOKEN=x" is not expected`},
		"root":          {func(c *content) { c.config["User"] = "0:0" }, `user is "0:0"`},
		"no user":       {func(c *content) { delete(c.config, "User") }, `user is ""`},
		"entrypoint":    {func(c *content) { c.config["Entrypoint"] = []string{"/bin/sh"} }, "it starts"},
		"other base":    {func(c *content) { c.history[0] = "other" }, "not built on the base image"},
	} {
		c := &content{
			config: map[string]any{
				"User": "65532:65532", "Env": []string{"PATH=/bin"}, "Entrypoint": []string{"/program"},
				"Labels": map[string]string{"org.opencontainers.image.version": "dev"},
			},
			history: []string{"base", "ARG VERSION=dev", "USER 65532:65532", `ENTRYPOINT ["/program"]`},
			layers:  [][]entry{baseLayer, {{"program", 0o555, binary}}},
		}
		test.change(c)
		path := testPath
		if name == "other program" {
			path = "cmd/other"
		}
		var problems []string
		if err := checkContent(c.save(t), base, path); err != nil {
			problems = strings.Split(err.Error(), "\n")
		}
		if test.want == "" && len(problems) > 0 {
			t.Errorf("%s: unexpected problems %q", name, problems)
		}
		if !strings.Contains(strings.Join(problems, "\n"), test.want) {
			t.Errorf("%s: got %q, want %q", name, problems, test.want)
		}
	}
}

func (c *content) add(e entry) { c.layers = append(c.layers, []entry{e}) }

func TestBaseImage(t *testing.T) {
	t.Parallel()
	pinned := "example.org/base@sha256:" + strings.Repeat("a", 64)
	for source, want := range map[string]string{
		"FROM golang@sha256:" + strings.Repeat("b", 64) + " AS build\nFROM " + pinned + "\n": pinned,
		"FROM " + pinned + " AS build\nFROM example.org/base:latest\n":                       "",
	} {
		name := filepath.Join(t.TempDir(), "Dockerfile")
		if err := os.WriteFile(name, []byte(source), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := baseImage(name); got != want || (err == nil) != (want != "") {
			t.Errorf("got %q, %v, want %q", got, err, want)
		}
	}
}
