// Package config reads program settings from flags and environment variables.
//
// Every setting has one name, written as a flag: "source-tls-cert-file" is the
// flag --source-tls-cert-file and the variable SOURCE_TLS_CERT_FILE. The flag
// wins over the variable, and the variable wins over the default.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Set is the group of settings of one program. Register the settings, call
// Load or LoadOrExit once, and only then read the returned pointers.
type Set struct {
	program  string
	settings []*setting
}

type setting struct {
	name     string
	usage    string
	fallback string // the default, as shown in the help and the logs
	required bool
	secret   bool
	isBool   bool
	parse    func(string) error

	flagSet   bool
	flagValue string
	current   string // the value in use, for logging; never filled in for secrets
}

// Option changes how a setting is handled.
type Option func(*setting)

// Required makes Load fail when the setting has no value.
func Required() Option {
	return func(s *setting) { s.required = true }
}

// New creates an empty set. The program name is only used in the help text.
func New(program string) *Set {
	return &Set{program: program}
}

// EnvName returns the environment variable that matches a setting name.
func EnvName(name string) string {
	return strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}

func (s *Set) add(st *setting, opts []Option) {
	for _, other := range s.settings {
		if other.name == st.name {
			panic("config: setting registered twice: " + st.name)
		}
	}
	for _, opt := range opts {
		opt(st)
	}
	st.current = st.fallback
	s.settings = append(s.settings, st)
}

// Var registers a setting with its own parser. The fallback is only shown to
// the user: the caller applies it before Load. The parser's error is shown
// after the rejected value, so it should say what is accepted.
func (s *Set) Var(name, fallback, usage string, parse func(string) error, opts ...Option) {
	s.add(&setting{name: name, fallback: fallback, usage: usage, parse: parse}, opts)
}

// String registers a text setting.
func (s *Set) String(name, fallback, usage string, opts ...Option) *string {
	value := fallback
	s.Var(name, fallback, usage, func(raw string) error {
		value = raw
		return nil
	}, opts...)
	return &value
}

// Int registers a whole number that must be between min and max.
func (s *Set) Int(name string, fallback, min, max int, usage string, opts ...Option) *int {
	value := fallback
	s.Var(name, strconv.Itoa(fallback), usage, func(raw string) error {
		n, err := strconv.Atoi(raw)
		if err != nil || n < min || n > max {
			return fmt.Errorf("must be a whole number from %d to %d", min, max)
		}
		value = n
		return nil
	}, opts...)
	return &value
}

// Duration registers a length of time, which must be greater than zero.
func (s *Set) Duration(name string, fallback time.Duration, usage string, opts ...Option) *time.Duration {
	value := fallback
	s.Var(name, fallback.String(), usage, func(raw string) error {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return errors.New("must be a positive duration such as 500ms, 30s or 5m")
		}
		value = d
		return nil
	}, opts...)
	return &value
}

// Bool registers an on/off setting. The flag can be given without a value.
func (s *Set) Bool(name string, fallback bool, usage string, opts ...Option) *bool {
	value := fallback
	s.boolVar(&value, name, usage, opts...)
	return &value
}

func (s *Set) boolVar(target *bool, name, usage string, opts ...Option) {
	s.add(&setting{
		name: name, fallback: strconv.FormatBool(*target), usage: usage, isBool: true,
		parse: func(raw string) error {
			b, err := strconv.ParseBool(raw)
			if err != nil {
				return errors.New("must be true or false")
			}
			*target = b
			return nil
		},
	}, opts)
}

// Secret registers a setting whose value is never logged or printed. Prefer the
// environment variable: flags are visible in the list of running processes.
func (s *Set) Secret(name, usage string, opts ...Option) *Secret {
	value := &Secret{}
	s.add(&setting{
		name: name, usage: usage, secret: true,
		parse: func(raw string) error {
			*value = NewSecret(raw)
			return nil
		},
	}, opts)
	return value
}

// Load reads every setting. It reports all problems at once, without ever
// including the value of a secret. It returns flag.ErrHelp, after writing the
// help to output, when the arguments ask for it.
func (s *Set) Load(args []string, lookupEnv func(string) (string, bool), output io.Writer) error {
	if err := s.parseFlags(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			s.writeHelp(output)
		}
		return err
	}
	var problems []error
	for _, st := range s.settings {
		if err := st.load(lookupEnv); err != nil {
			problems = append(problems, err)
		}
	}
	return errors.Join(problems...)
}

// LoadOrExit loads the settings from the command line and the environment. If
// any is missing or invalid it explains why and stops the program.
func (s *Set) LoadOrExit() {
	err := s.Load(os.Args[1:], os.LookupEnv, os.Stdout)
	switch {
	case err == nil:
	case errors.Is(err, flag.ErrHelp):
		os.Exit(0)
	default:
		fmt.Fprintf(os.Stderr, "%s: invalid configuration:\n%v\nUse --help to list all settings.\n", s.program, err)
		os.Exit(2)
	}
}

// LogValue lists every setting and the value in use, hiding secrets, so the
// whole set can be logged at start.
func (s *Set) LogValue() slog.Value {
	attrs := make([]slog.Attr, 0, len(s.settings))
	for _, st := range s.settings {
		attrs = append(attrs, slog.String(st.name, st.current))
	}
	return slog.GroupValue(attrs...)
}

func (s *Set) parseFlags(args []string) error {
	flags := flag.NewFlagSet(s.program, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.Usage = func() {}
	for _, st := range s.settings {
		flags.Var((*recordedFlag)(st), st.name, st.usage)
	}
	if err := flags.Parse(args); err != nil {
		// This one repeats the whole argument, which could contain a secret.
		if strings.HasPrefix(err.Error(), "bad flag syntax") {
			return errors.New("badly written flag: use --name=value")
		}
		return err
	}
	if flags.NArg() > 0 {
		// Not repeated in the message: it could be a misplaced secret.
		return errors.New("unexpected argument that does not belong to any flag: use --name=value")
	}
	return nil
}

func (st *setting) load(lookupEnv func(string) (string, bool)) error {
	env := EnvName(st.name)
	raw, origin := st.flagValue, "--"+st.name
	if !st.flagSet {
		// An empty variable counts as not set, as is usual in containers.
		raw, _ = lookupEnv(env)
		origin = env
		if raw == "" {
			if st.required {
				return st.missing(env)
			}
			return nil // keep the default
		}
	}
	if st.required && raw == "" {
		return st.missing(env)
	}
	if err := st.parse(raw); err != nil {
		if st.secret {
			return fmt.Errorf("invalid value for %s", origin)
		}
		return fmt.Errorf("invalid value %q for %s: %w", raw, origin, err)
	}
	st.current = raw
	if st.secret {
		st.current = redacted
	}
	return nil
}

func (st *setting) missing(env string) error {
	return fmt.Errorf("missing required setting: use --%s or %s (%s)", st.name, env, st.usage)
}

func (s *Set) writeHelp(output io.Writer) {
	fmt.Fprintf(output, "Settings of %s, as a flag or an environment variable:\n", s.program)
	for _, st := range s.settings {
		note := ""
		switch {
		case st.required:
			note = " (required)"
		case st.fallback != "":
			note = fmt.Sprintf(" (default %s)", st.fallback)
		}
		fmt.Fprintf(output, "  --%s, %s\n      %s%s\n", st.name, EnvName(st.name), st.usage, note)
	}
}

// recordedFlag only records what was given. Parsing happens later, in one place,
// so that errors for flags and variables look the same and never show secrets.
type recordedFlag setting

func (f *recordedFlag) Set(raw string) error {
	f.flagSet, f.flagValue = true, raw
	return nil
}

func (f *recordedFlag) String() string   { return "" }
func (f *recordedFlag) IsBoolFlag() bool { return f.isBool }
