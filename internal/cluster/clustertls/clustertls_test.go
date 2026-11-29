package clustertls

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A node certificate from the CA is accepted, one from another CA isn't,
// and a client without a certificate is refused.
func TestMutualTLS(t *testing.T) {
	ca, err := NewCA(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	_, certPEM, keyPEM, err := ca.Issue("n1", []string{"127.0.0.1"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	caKey, _ := ca.KeyPEM()
	for name, b := range map[string][]byte{"ca.pem": ca.CertPEM(), "ca-key.pem": caKey, "n1.pem": certPEM, "n1-key.pem": keyPEM} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := Load(filepath.Join(dir, "n1.pem"), filepath.Join(dir, "n1-key.pem"), filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	reloaded, err := LoadCA(ca.CertPEM(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	n2, _, _, err := reloaded.Issue("n2", []string{"127.0.0.1"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	other, _ := NewCA(time.Hour)
	stranger, _, _, _ := other.Issue("x", []string{"127.0.0.1"}, time.Hour)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _ = c.(*tls.Conn).Handshake(); _, _ = c.Write([]byte{1}); c.Close() }()
		}
	}()
	try := func(c *tls.Config) error {
		conn, err := tls.Dial("tcp", ln.Addr().String(), c)
		if err != nil {
			return err
		}
		defer conn.Close()
		_, err = conn.Read(make([]byte, 1))
		return err
	}
	if err := try(Config(n2, ca.Pool())); err != nil {
		t.Fatalf("peer from the same CA refused: %v", err)
	}
	if err := try(Config(stranger, ca.Pool())); err == nil {
		t.Fatal("certificate from another CA accepted")
	}
	if err := try(&tls.Config{RootCAs: ca.Pool(), MinVersion: tls.VersionTLS13}); err == nil {
		t.Fatal("client without a certificate accepted")
	}
}

// TestCertificateValidityAndReload checks Load refuses an expired
// certificate and that a renewed certificate written over the old files
// is what the next handshake presents, without loading again.
func TestCertificateValidityAndReload(t *testing.T) {
	ca, err := NewCA(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile, caFile := filepath.Join(dir, "n1.pem"), filepath.Join(dir, "n1-key.pem"), filepath.Join(dir, "ca.pem")
	write := func(validFor time.Duration) {
		t.Helper()
		_, certPEM, keyPEM, err := ca.Issue("n1", []string{"127.0.0.1"}, validFor)
		if err != nil {
			t.Fatal(err)
		}
		for name, b := range map[string][]byte{caFile: ca.CertPEM(), certFile: certPEM, keyFile: keyPEM} {
			if err := os.WriteFile(name, b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}

	write(-time.Hour) // NotAfter an hour ago
	if _, err := Load(certFile, keyFile, caFile); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expired certificate: %v, want an expired error", err)
	}

	write(time.Hour)
	cfg, err := Load(certFile, keyFile, caFile)
	if err != nil {
		t.Fatal(err)
	}
	first, _ := cfg.GetCertificate(nil)
	write(2 * time.Hour)
	time.Sleep(1100 * time.Millisecond) // reloads are checked at most once a second
	second, _ := cfg.GetCertificate(nil)
	if second.Leaf.SerialNumber.Cmp(first.Leaf.SerialNumber) == 0 {
		t.Fatal("renewed certificate was not picked up")
	}
	client, _ := cfg.GetClientCertificate(nil)
	if client != second {
		t.Fatal("client side presents a different certificate than the server side")
	}

	// A broken rewrite keeps the current certificate.
	if err := os.WriteFile(certFile, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)
	if kept, _ := cfg.GetCertificate(nil); kept != second {
		t.Fatal("a broken certificate file replaced the working one")
	}
}
