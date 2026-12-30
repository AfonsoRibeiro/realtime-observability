// Package pulsartest has what tests need to use a real Pulsar: a container,
// throwaway certificates and small helpers. Only tests import it.
package pulsartest

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
)

// Every certificate used in the tests is generated here and thrown away.

// Authority is a certificate authority.
type Authority struct {
	Cert *x509.Certificate
	key  *ecdsa.PrivateKey
	PEM  []byte
}

// Identity is a certificate with its private key, in PEM format.
type Identity struct{ Cert, Key []byte }

// Must returns the value, or panics if there is an error.
func Must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func newKey() *ecdsa.PrivateKey {
	return Must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
}

func certTemplate(name string) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber: Must(rand.Int(rand.Reader, big.NewInt(1<<62))),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
	}
}

func encodePEM(kind string, content []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: content})
}

// NewAuthority creates a certificate authority.
func NewAuthority(name string) *Authority {
	key, template := newKey(), certTemplate(name)
	template.IsCA, template.BasicConstraintsValid = true, true
	template.KeyUsage = x509.KeyUsageCertSign
	der := Must(x509.CreateCertificate(rand.Reader, template, template, key.Public(), key))
	return &Authority{Cert: Must(x509.ParseCertificate(der)), key: key, PEM: encodePEM("CERTIFICATE", der)}
}

// Issue creates a certificate for a client, or for a server with those hosts.
func (a *Authority) Issue(name string, hosts ...string) Identity {
	key, template := newKey(), certTemplate(name)
	template.DNSNames = hosts
	template.KeyUsage = x509.KeyUsageDigitalSignature
	template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	der := Must(x509.CreateCertificate(rand.Reader, template, a.Cert, key.Public(), a.key))
	return Identity{
		Cert: encodePEM("CERTIFICATE", der),
		Key:  encodePEM("PRIVATE KEY", Must(x509.MarshalPKCS8PrivateKey(key))),
	}
}

// WriteFile creates or replaces a file.
func WriteFile(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TLSSettings writes the certificates to files and returns settings using them.
func TLSSettings(t *testing.T, url string, client Identity, trusted *Authority) config.Connection {
	t.Helper()
	dir := t.TempDir()
	settings := config.Connection{
		Name: config.Source, PulsarURL: url,
		TLSCertFile: filepath.Join(dir, "client.crt"),
		TLSKeyFile:  filepath.Join(dir, "client.key"),
		TLSCAFile:   filepath.Join(dir, "ca.crt"),
	}
	ReplaceFiles(t, settings, client, trusted)
	return settings
}

// ReplaceFiles writes new certificates to the files of the settings.
func ReplaceFiles(t *testing.T, settings config.Connection, client Identity, trusted *Authority) {
	t.Helper()
	WriteFile(t, settings.TLSCertFile, client.Cert)
	WriteFile(t, settings.TLSKeyFile, client.Key)
	WriteFile(t, settings.TLSCAFile, trusted.PEM)
}

// LogBuffer collects logs written by many goroutines.
type LogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *LogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *LogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Eventually waits until the condition is true, and fails the test after the limit.
func Eventually(t *testing.T, limit time.Duration, what string, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(limit); !condition(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: %s", what)
		}
	}
}
