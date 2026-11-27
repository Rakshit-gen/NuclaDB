package clustertls

import (
	"crypto/tls"
	"os"
	"path/filepath"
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
