package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func env(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

func TestPrecedence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{"default", nil, nil, "default"},
		{"environment over default", nil, map[string]string{"EXAMPLE_NAME": "env"}, "env"},
		{"flag over environment", []string{"--example-name=flag"}, map[string]string{"EXAMPLE_NAME": "env"}, "flag"},
		{"flag as two arguments", []string{"--example-name", "flag"}, nil, "flag"},
		{"empty variable counts as not set", nil, map[string]string{"EXAMPLE_NAME": ""}, "default"},
		{"empty flag wins", []string{"--example-name="}, map[string]string{"EXAMPLE_NAME": "env"}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			set := New("test")
			got := set.String("example-name", "default", "an example")
			if err := set.Load(tt.args, env(tt.env), io.Discard); err != nil {
				t.Fatal(err)
			}
			if *got != tt.want {
				t.Errorf("got %q, want %q", *got, tt.want)
			}
		})
	}
}

func TestTypes(t *testing.T) {
	t.Parallel()
	set := New("test")
	number := set.Int("number", 1, 1, 10, "a number")
	wait := set.Duration("wait", time.Second, "a duration")
	on := set.Bool("on", false, "a switch")
	off := set.Bool("off", true, "a switch")
	untouched := set.Int("untouched", 7, 1, 10, "a number")
	err := set.Load([]string{"--on", "--number", "5"}, env(map[string]string{"WAIT": "2m", "OFF": "false"}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if *number != 5 || *wait != 2*time.Minute || !*on || *off || *untouched != 7 {
		t.Errorf("got %d %s %t %t %d", *number, *wait, *on, *off, *untouched)
	}
}

func TestProblemsAreReportedTogether(t *testing.T) {
	t.Parallel()
	set := New("test")
	set.Int("number", 1, 1, 10, "a number")
	set.Duration("wait", time.Second, "a duration")
	set.Bool("on", false, "a switch")
	set.String("needed", "", "an important value", Required())
	err := set.Load([]string{"--number=11", "--on=maybe"}, env(map[string]string{"WAIT": "-1s"}), io.Discard)
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{
		`invalid value "11" for --number: must be a whole number from 1 to 10`,
		`invalid value "-1s" for WAIT: must be a positive duration`,
		`invalid value "maybe" for --on: must be true or false`,
		`missing required setting: use --needed or NEEDED (an important value)`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in:\n%v", want, err)
		}
	}
}

func TestRequiredFlagCannotBeEmpty(t *testing.T) {
	t.Parallel()
	set := New("test")
	set.String("needed", "", "a value", Required())
	err := set.Load([]string{"--needed="}, env(map[string]string{"NEEDED": "x"}), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "missing required setting") {
		t.Errorf("got %v", err)
	}
}

func TestUnknownFlag(t *testing.T) {
	t.Parallel()
	err := New("test").Load([]string{"--unknown=1"}, env(nil), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "unknown") {
		t.Errorf("got %v", err)
	}
}

func TestHelp(t *testing.T) {
	t.Parallel()
	set := New("test")
	set.Int("example-number", 3, 1, 10, "a number")
	set.String("needed", "", "a value", Required())
	var out bytes.Buffer
	if err := set.Load([]string{"--help"}, env(nil), &out); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("got %v", err)
	}
	for _, want := range []string{"--example-number, EXAMPLE_NUMBER", "a number (default 3)", "a value (required)"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in:\n%s", want, out.String())
		}
	}
}

func TestConnectionNames(t *testing.T) {
	t.Parallel()
	set := New("test")
	source, dest := set.Connection(Source), set.Connection(Dest)
	err := set.Load([]string{"--source-tls-cert-file=/flag/cert", "--dest-allow-insecure"}, env(map[string]string{
		"SOURCE_PULSAR_URL":    "pulsar+ssl://source.example:6651",
		"SOURCE_TLS_CERT_FILE": "/env/cert",
		"SOURCE_TLS_KEY_FILE":  "/env/key",
		"SOURCE_TLS_CA_FILE":   "/env/ca",
		"DEST_PULSAR_URL":      "pulsar://dest.example:6650",
	}), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	wantSource := Connection{
		Name: "source", PulsarURL: "pulsar+ssl://source.example:6651",
		TLSCertFile: "/flag/cert", TLSKeyFile: "/env/key", TLSCAFile: "/env/ca",
	}
	wantDest := Connection{Name: "dest", PulsarURL: "pulsar://dest.example:6650", AllowInsecure: true}
	if *source != wantSource || *dest != wantDest {
		t.Errorf("got %+v and %+v", *source, *dest)
	}
}

const hidden = "do-not-show-me"

func TestSecretIsNeverShown(t *testing.T) {
	t.Parallel()
	set := New("test")
	secret := set.Secret("example-password", "a password")
	name := set.String("example-name", "", "a name")
	if err := set.Load(nil, env(map[string]string{"EXAMPLE_PASSWORD": hidden, "EXAMPLE_NAME": "visible"}), io.Discard); err != nil {
		t.Fatal(err)
	}
	if secret.Reveal() != hidden || !secret.IsSet() || *name != "visible" {
		t.Fatal("the values were not loaded")
	}

	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, nil))
	exported := struct{ Password Secret }{*secret}
	unexported := struct{ password Secret }{*secret}
	logger.Info("start", "settings", set, "secret", *secret, "pointer", secret, "exported", exported, "unexported", unexported)
	slog.New(slog.NewTextHandler(&out, nil)).Info("start", "settings", set, "secret", *secret, "unexported", unexported)
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
		fmt.Fprintf(&out, verb+verb+verb+verb, *secret, secret, exported, unexported)
	}
	encoded, err := json.Marshal(exported)
	if err != nil {
		t.Fatal(err)
	}
	out.Write(encoded)
	hexValue := fmt.Sprintf("%x", hidden)
	if strings.Contains(out.String(), hidden) || strings.Contains(out.String(), hexValue) {
		t.Errorf("the secret was shown:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "visible") || !strings.Contains(out.String(), redacted) {
		t.Errorf("the settings were not logged:\n%s", out.String())
	}
}

func TestSecretIsNotInErrorsOrHelp(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"--example-password", hidden, "--number=x"},
		{"--example-password", "x", hidden},
		{"--=" + hidden},
		{"---example-password=" + hidden},
		{"--example-password", hidden, "--help"},
	} {
		set := New("test")
		set.Secret("example-password", "a password", Required())
		set.Int("number", 1, 1, 10, "a number")
		var out bytes.Buffer
		err := set.Load(args, env(nil), &out)
		if err == nil {
			t.Errorf("%q: expected an error", args)
			continue
		}
		if strings.Contains(err.Error()+out.String(), hidden) {
			t.Errorf("the secret was shown: %v\n%s", err, out.String())
		}
	}
}

// TestLoadOrExit runs this test binary again as a program with bad settings.
func TestLoadOrExit(t *testing.T) {
	if os.Getenv("CONFIG_TEST_CHILD") == "1" {
		os.Args = os.Args[:1]
		set := New("example")
		set.Connection(Source)
		set.LoadOrExit()
		fmt.Println("still running")
		os.Exit(0)
	}
	t.Parallel()
	cmd := exec.Command(os.Args[0], "-test.run=^TestLoadOrExit$")
	cmd.Env = append(os.Environ(), "CONFIG_TEST_CHILD=1", "SOURCE_PULSAR_URL=")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Errorf("got %v, want exit code 2", err)
	}
	if !strings.Contains(string(out), "missing required setting: use --source-pulsar-url or SOURCE_PULSAR_URL") {
		t.Errorf("unclear message:\n%s", out)
	}
}
