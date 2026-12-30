package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"debug/buildinfo"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
)

const (
	programFile = "program"                           // the only file that an image adds to the base
	publicCAs   = "etc/ssl/certs/ca-certificates.crt" // the only certificates allowed, and only from the base
)

var (
	// With some content, because programs that read PEM files contain the headers.
	privateKey  = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----\s+[A-Za-z0-9+/=:,\- \r\n]{40}`)
	certificate = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*CERTIFICATE-----\s+[A-Za-z0-9+/=\r\n]{40}`)

	confidentialName = regexp.MustCompile(`(?i)(^|/)(\.env(\..*)?|[^/]*\.(env|key|pem|p12|pfx|jks|keystore|crt|cer|der)|id_(rsa|dsa|ecdsa|ed25519))$`)

	// Text long enough to be part of a secret.
	programText = regexp.MustCompile(`[\t\n\r\x20-\x7e]{8,}`)

	// Every build step that the Dockerfile adds to the base image.
	expectedStep = regexp.MustCompile(`^(ARG (VERSION|COMMIT)=\S*` +
		`|LABEL org\.opencontainers\.image\.version=\S* org\.opencontainers\.image\.revision=\S*` +
		`|COPY --chmod=0555 /program /program # buildkit|USER 65532:65532|ENTRYPOINT \["/program"\])$`)
	expectedLabels = []string{"org.opencontainers.image.revision", "org.opencontainers.image.version"}
)

// image is an exported image.
type image struct {
	Config struct {
		User         string
		Env          []string
		Labels       map[string]string
		Entrypoint   []string
		Cmd          []string
		Volumes      map[string]any
		ExposedPorts map[string]any
	}
	RootFS struct {
		DiffIDs []string `json:"diff_ids"`
	}
	History []struct {
		CreatedBy string `json:"created_by"`
		Comment   string
	}
	layers [][]file
}

type file struct {
	*tar.Header
	content []byte
}

// checkContent prints what is in an image, and returns everything that should
// not be there. It reads each layer by itself, so it also sees files that a
// later layer deleted, which are still public.
func checkContent(imageFile, baseFile, programPath string) error {
	img, err := readImage(imageFile)
	if err != nil {
		return err
	}
	base, err := readImage(baseFile)
	if err != nil {
		return err
	}
	img.print(len(base.layers))
	var problems []error
	for _, problem := range img.problems(base, programPath) {
		problems = append(problems, errors.New(problem))
	}
	return errors.Join(problems...)
}

// writeProgramText writes the readable text of every /program in an image, one
// piece per line.
func writeProgramText(imageFile, textFile string) error {
	img, err := readImage(imageFile)
	if err != nil {
		return err
	}
	var text [][]byte
	for _, layer := range img.layers {
		for _, f := range layer {
			if path.Clean(f.Name) == programFile {
				text = append(text, programText.FindAll(f.content, -1)...)
			}
		}
	}
	return os.WriteFile(textFile, bytes.Join(text, []byte("\n")), 0o600)
}

func (img *image) problems(base *image, programPath string) []string {
	var problems []string
	add := func(format string, values ...any) { problems = append(problems, fmt.Sprintf(format, values...)) }

	inBase := len(base.RootFS.DiffIDs)
	if len(img.RootFS.DiffIDs) < inBase || !slices.Equal(img.RootFS.DiffIDs[:inBase], base.RootFS.DiffIDs) ||
		len(img.History) < len(base.History) || !slices.Equal(img.History[:len(base.History)], base.History) {
		add("it is not built on the base image of the Dockerfile")
		return problems
	}

	found := false
	for i, layer := range img.layers {
		for _, f := range layer {
			fromBase := i < inBase
			name := path.Clean(f.Name)
			publicCertificates := fromBase && name == publicCAs
			if privateKey.Match(f.content) {
				add("layer %d: %s has a private key", i+1, name)
			}
			if certificate.Match(f.content) && !publicCertificates {
				add("layer %d: %s has a certificate", i+1, name)
			}
			if confidentialName.MatchString(name) && !publicCertificates {
				add("layer %d: %s has the name of a confidential file", i+1, name)
			}
			if fromBase {
				continue
			}
			if name != programFile || f.Typeflag != tar.TypeReg {
				add("layer %d: %s is not expected", i+1, name)
				continue
			}
			found = true
			if f.Mode != 0o555 {
				add("the program has mode %o instead of 555", f.Mode)
			}
			info, err := buildinfo.Read(bytes.NewReader(f.content))
			if err != nil {
				add("/%s is not a Go program: %v", name, err)
			} else if !strings.HasSuffix(info.Path, "/"+programPath) {
				add("the program is %s instead of %s", info.Path, programPath)
			}
		}
	}
	if !found {
		add("the program is missing")
	}

	for _, variable := range img.Config.Env {
		if !slices.Contains(base.Config.Env, variable) {
			add("the variable %s is not expected", variable)
		}
	}
	for _, label := range slices.Sorted(maps.Keys(img.Config.Labels)) {
		if !slices.Contains(expectedLabels, label) {
			add("the label %s is not expected", label)
		}
	}
	for _, step := range img.History[len(base.History):] {
		if !expectedStep.MatchString(step.CreatedBy) {
			add("the build step %q is not expected", step.CreatedBy)
		}
	}
	if !regexp.MustCompile(`^[1-9][0-9]*(:[0-9]+)?$`).MatchString(img.Config.User) {
		add("the user is %q instead of a number other than 0", img.Config.User)
	}
	if !slices.Equal(img.Config.Entrypoint, []string{"/" + programFile}) || len(img.Config.Cmd) > 0 {
		add("it starts %q %q instead of the program", img.Config.Entrypoint, img.Config.Cmd)
	}
	if len(img.Config.Volumes) > 0 || len(img.Config.ExposedPorts) > 0 {
		add("volumes or ports are not expected")
	}
	return problems
}

func (img *image) print(inBase int) {
	fmt.Println("\nContent of the image")
	for i, layer := range img.layers {
		origin := "base"
		if i >= inBase {
			origin = "added"
		}
		for _, f := range layer {
			fmt.Printf("  file      layer %d (%s) %s %d %s\n", i+1, origin, f.FileInfo().Mode(), f.Size, f.Name)
		}
	}
	for _, variable := range img.Config.Env {
		fmt.Println("  variable ", variable)
	}
	for _, label := range slices.Sorted(maps.Keys(img.Config.Labels)) {
		fmt.Printf("  label     %s=%s\n", label, img.Config.Labels[label])
	}
	for _, step := range img.History {
		fmt.Println("  step     ", step.CreatedBy)
	}
	fmt.Println("  user     ", img.Config.User)
}

// readImage reads a file written by "docker save" with one image.
func readImage(name string) (*image, error) {
	archive, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer archive.Close()
	files, err := readTar(archive)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	content := map[string][]byte{}
	for _, f := range files {
		content[f.Name] = f.content
	}

	var manifest []struct {
		Config string
		Layers []string
	}
	if err := json.Unmarshal(content["manifest.json"], &manifest); err != nil || len(manifest) != 1 {
		return nil, fmt.Errorf("%s does not have exactly one image (%v)", name, err)
	}
	img := &image{}
	if err := json.Unmarshal(content[manifest[0].Config], img); err != nil {
		return nil, fmt.Errorf("read the settings of %s: %w", name, err)
	}
	for _, layer := range manifest[0].Layers {
		files, err := readTar(bytes.NewReader(content[layer]))
		if err != nil {
			return nil, fmt.Errorf("read layer %s of %s: %w", layer, name, err)
		}
		img.layers = append(img.layers, files)
	}
	if len(img.layers) == 0 || len(img.layers) != len(img.RootFS.DiffIDs) {
		return nil, fmt.Errorf("%s has %d layers, but its settings list %d", name, len(img.layers), len(img.RootFS.DiffIDs))
	}
	return img, nil
}

// readTar reads every entry, from a file that can be compressed.
func readTar(source io.Reader) ([]file, error) {
	buffered := bufio.NewReader(source)
	source = buffered
	if start, _ := buffered.Peek(2); bytes.Equal(start, []byte{0x1f, 0x8b}) {
		unzipped, err := gzip.NewReader(buffered)
		if err != nil {
			return nil, err
		}
		source = unzipped
	}
	var files []file
	for reader := tar.NewReader(source); ; {
		header, err := reader.Next()
		if err == io.EOF {
			return files, nil
		}
		if err != nil {
			return nil, err
		}
		content, err := io.ReadAll(reader)
		if err != nil {
			return nil, err
		}
		files = append(files, file{header, content})
	}
}
