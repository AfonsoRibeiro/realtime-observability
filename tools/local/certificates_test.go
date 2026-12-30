package main

import (
	"crypto/tls"
	"crypto/x509"
	"os"
	"path/filepath"
	"testing"
)

func TestCertificates(t *testing.T) {
	dir := t.TempDir()
	if err := createCertificates(dir); err != nil {
		t.Fatal(err)
	}
	for name, use := range map[string]x509.ExtKeyUsage{"server": x509.ExtKeyUsageServerAuth, "client": x509.ExtKeyUsageClientAuth} {
		file := func(file string) string { return filepath.Join(dir, name, file) }
		pair, err := tls.LoadX509KeyPair(file("tls.crt"), file("tls.key"))
		if err != nil {
			t.Fatal(err)
		}
		ca, err := os.ReadFile(file("ca.crt"))
		if err != nil {
			t.Fatal(err)
		}
		roots := x509.NewCertPool()
		roots.AppendCertsFromPEM(ca)
		options := x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{use}}
		if name == "server" {
			options.DNSName = "pulsar.services"
		}
		if _, err := pair.Leaf.Verify(options); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if info, err := os.Stat(file("tls.key")); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("%s: the key must be readable only by its owner, got %v (%v)", name, info.Mode(), err)
		}
	}
}

func TestPlanNames(t *testing.T) {
	for plan, valid := range map[string]bool{
		"plan-003": true, "plan-003-b": true, "": false, "services": false, "kube-system": false, "plan-": false, "plan-000": false,
	} {
		if err := checkPlan(plan); (err == nil) != valid {
			t.Errorf("%q: got %v, want valid %v", plan, err, valid)
		}
	}
}
