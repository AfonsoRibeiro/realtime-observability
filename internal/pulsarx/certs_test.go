package pulsarx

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

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

type identity struct{ cert, key []byte }

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func newKey() *ecdsa.PrivateKey {
	return must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
}

func certTemplate(name string) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber: must(rand.Int(rand.Reader, big.NewInt(1<<62))),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
	}
}

func encodePEM(kind string, content []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: content})
}

func newAuthority(name string) *authority {
	key, template := newKey(), certTemplate(name)
	template.IsCA, template.BasicConstraintsValid = true, true
	template.KeyUsage = x509.KeyUsageCertSign
	der := must(x509.CreateCertificate(rand.Reader, template, template, key.Public(), key))
	return &authority{cert: must(x509.ParseCertificate(der)), key: key, pem: encodePEM("CERTIFICATE", der)}
}

// issue creates a certificate for a client, or for a server with those hosts.
func (a *authority) issue(name string, hosts ...string) identity {
	key, template := newKey(), certTemplate(name)
	template.DNSNames = hosts
	template.KeyUsage = x509.KeyUsageDigitalSignature
	template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	der := must(x509.CreateCertificate(rand.Reader, template, a.cert, key.Public(), a.key))
	return identity{
		cert: encodePEM("CERTIFICATE", der),
		key:  encodePEM("PRIVATE KEY", must(x509.MarshalPKCS8PrivateKey(key))),
	}
}

func writeFile(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

// tlsSettings writes the certificates to files and returns settings using them.
func tlsSettings(t *testing.T, url string, client identity, trusted *authority) config.Connection {
	t.Helper()
	dir := t.TempDir()
	settings := config.Connection{
		Name: config.Source, PulsarURL: url,
		TLSCertFile: filepath.Join(dir, "client.crt"),
		TLSKeyFile:  filepath.Join(dir, "client.key"),
		TLSCAFile:   filepath.Join(dir, "ca.crt"),
	}
	replaceFiles(t, settings, client, trusted)
	return settings
}

func replaceFiles(t *testing.T, settings config.Connection, client identity, trusted *authority) {
	t.Helper()
	writeFile(t, settings.TLSCertFile, client.cert)
	writeFile(t, settings.TLSKeyFile, client.key)
	writeFile(t, settings.TLSCAFile, trusted.pem)
}

// logBuffer collects logs written by many goroutines.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func eventually(t *testing.T, limit time.Duration, what string, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(limit); !condition(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: %s", what)
		}
	}
}
