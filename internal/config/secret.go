package config

import (
	"fmt"
	"log/slog"
)

const redacted = "[redacted]"

// Secret holds a value that must not be shown. Printing, logging or encoding it
// gives "[redacted]"; only Reveal returns the value.
type Secret struct {
	// A pointer, because fmt ignores the methods of unexported fields and would
	// otherwise print the text when a Secret is inside another struct.
	value *string
}

// NewSecret wraps a value.
func NewSecret(value string) Secret { return Secret{value: &value} }

// Reveal returns the real value. Use it only where the value is needed.
func (s Secret) Reveal() string {
	if s.value == nil {
		return ""
	}
	return *s.value
}

// IsSet reports whether there is a value.
func (s Secret) IsSet() bool { return s.Reveal() != "" }

// Format covers every fmt verb.
func (s Secret) Format(f fmt.State, _ rune) { fmt.Fprint(f, redacted) }

func (s Secret) String() string { return redacted }

// LogValue covers log/slog.
func (s Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// MarshalText covers JSON and other encoders.
func (s Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }
