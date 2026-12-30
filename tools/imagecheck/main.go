// Imagecheck makes sure that an image can be published: Trivy finds nothing in
// it, and it has only the base image and one program. It runs every check, even
// after one fails, and exits with 1 if there is any problem.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
)

const trivyImage = "aquasec/trivy:0.77.0@sha256:6c905f47039ccead7e05e9c452b9a880e02d5a410d7eb6b70fa71fd9f7f54a36"

func main() {
	program := flag.String("program", "", "the program of cmd/ that the image must contain")
	dockerfile := flag.String("dockerfile", "Dockerfile", "the file the image was built from, which names the base image")
	flag.Parse()
	if *program == "" || flag.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: imagecheck -program=NAME IMAGE")
		os.Exit(2)
	}
	if err := run(flag.Arg(0), *program, *dockerfile); err != nil {
		fmt.Fprintf(os.Stderr, "\nFAILED: %s must not be published\n%v\n", flag.Arg(0), err)
		os.Exit(1)
	}
	fmt.Printf("\nPASSED: no problem was found in %s\n", flag.Arg(0))
}

func run(image, program, dockerfile string) error {
	base, err := baseImage(dockerfile)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "imagecheck")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	// Everything is checked in exported files, so that Trivy, which is a program
	// from outside, does not need access to Docker.
	imageFile, baseFile := filepath.Join(dir, "image.tar"), filepath.Join(dir, "base.tar")
	for _, args := range [][]string{
		{"pull", "--quiet", "--platform", "linux/amd64", base},
		{"save", "--output", baseFile, base},
		{"save", "--output", imageFile, image},
	} {
		if err := docker(args...); err != nil {
			return err
		}
	}
	textFile := filepath.Join(dir, "program.txt")
	if err := writeProgramText(imageFile, textFile); err != nil {
		return err
	}
	return errors.Join(
		trivy("vulnerability", "image", imageFile, "--scanners", "vuln", "--severity", "HIGH,CRITICAL"),
		trivy("secret", "image", imageFile, "--scanners", "secret", "--image-config-scanners", "secret"),
		// Trivy skips programs, so it gets the text inside them as a normal file.
		trivy("secret inside the program", "filesystem", textFile, "--scanners", "secret"),
		checkContent(imageFile, baseFile, "cmd/"+program),
	)
}

// baseImage returns the image of the last stage of the Dockerfile.
func baseImage(dockerfile string) (string, error) {
	content, err := os.ReadFile(dockerfile)
	if err != nil {
		return "", err
	}
	stages := regexp.MustCompile(`(?m)^FROM (\S+@sha256:[0-9a-f]{64})?`).FindAllStringSubmatch(string(content), -1)
	if len(stages) == 0 || stages[len(stages)-1][1] == "" {
		return "", fmt.Errorf("the base image in %s is not pinned by digest", dockerfile)
	}
	return stages[len(stages)-1][1], nil
}

func docker(args ...string) error {
	cmd := exec.Command("docker", args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("docker %s: %w", args[0], err)
	}
	return nil
}

// trivySawProblem is the exit code of Trivy when it finds something. It uses 1
// when it cannot run.
const trivySawProblem = 3

// trivy scans an exported image or a text file, and fails if it finds what it
// looks for. It updates its database when there is a newer one, and keeps it in
// the user's cache folder.
func trivy(lookFor, kind, target string, options ...string) error {
	cache, err := os.UserCacheDir()
	if err != nil {
		return err
	}
	cache = filepath.Join(cache, "realtime-observability", "trivy")
	if err := os.MkdirAll(cache, 0o755); err != nil {
		return err
	}
	inside := "/scan/" + filepath.Base(target)
	args := []string{
		"run", "--rm", "--user", strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--volume", cache + ":/cache", "--volume", target + ":" + inside + ":ro",
		trivyImage, kind, "--cache-dir", "/cache", "--no-progress", "--exit-code", strconv.Itoa(trivySawProblem),
	}
	args = append(args, options...)
	if kind == "image" {
		args = append(args, "--input")
	}
	fmt.Printf("\nTrivy, looking for a %s\n", lookFor)
	err = docker(append(args, inside)...)
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == trivySawProblem {
		return fmt.Errorf("Trivy found a %s", lookFor)
	}
	if err != nil {
		return fmt.Errorf("Trivy could not look for a %s: %w", lookFor, err)
	}
	return nil
}
