// Package clustertls loads the mutual-TLS settings cluster nodes use with
// each other: Raft, WAL replication, routed API calls and health probes.
// Every node presents a certificate signed by the cluster CA and accepts
// only peers that do the same.
package clustertls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

var errNoPEM = errors.New("clustertls: no PEM block")

// warnBefore is how long before expiry a node's certificate is reported.
const warnBefore = 30 * 24 * time.Hour

// Load reads a node certificate and key and the CA that signs every
// node's certificate. The result works on both ends of a connection.
// It refuses a certificate outside its validity period. Each handshake
// re-reads the pair if either file changed, so a renewed certificate
// takes effect without a restart; if the new files don't load, the node
// keeps the old certificate and logs why.
// Known limit: no revocation (CRL or OCSP). To shut out a node whose key
// leaked, issue the others from a new CA and restart them on it.
func Load(certFile, keyFile, caFile string) (*tls.Config, error) {
	kp := &keyPair{certFile: certFile, keyFile: keyFile}
	cert, err := kp.load()
	if err != nil {
		return nil, err
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("clustertls: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("clustertls: no certificates in " + caFile)
	}
	cfg := Config(*cert, pool)
	cfg.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return kp.get(), nil }
	cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return kp.get(), nil }
	return cfg, nil
}

// keyPair is a certificate and key on disk, reloaded when they change.
type keyPair struct {
	certFile, keyFile string

	mu      sync.Mutex
	stamp   string // both files' sizes and modification times
	cert    *tls.Certificate
	checked time.Time
}

// load reads the pair and checks it is valid now.
func (k *keyPair) load() (*tls.Certificate, error) {
	stamp := k.fileStamp()
	cert, err := tls.LoadX509KeyPair(k.certFile, k.keyFile)
	if err != nil {
		return nil, fmt.Errorf("clustertls: %w", err)
	}
	if err := checkValidity(cert.Leaf, time.Now()); err != nil {
		return nil, err
	}
	k.stamp, k.cert = stamp, &cert
	return &cert, nil
}

// get returns the current certificate, reloading it at most once a
// second when the files changed.
func (k *keyPair) get() *tls.Certificate {
	k.mu.Lock()
	defer k.mu.Unlock()
	if now := time.Now(); now.Sub(k.checked) >= time.Second {
		k.checked = now
		if k.fileStamp() != k.stamp {
			old := k.cert
			if _, err := k.load(); err != nil {
				log.Printf("clustertls: keeping the current certificate: %v", err)
				k.cert = old
			} else {
				log.Printf("clustertls: loaded the new certificate from %s", k.certFile)
			}
		}
	}
	return k.cert
}

func (k *keyPair) fileStamp() string {
	var s string
	for _, f := range []string{k.certFile, k.keyFile} {
		if fi, err := os.Stat(f); err == nil {
			s += fmt.Sprintf("%d:%d;", fi.Size(), fi.ModTime().UnixNano())
		}
	}
	return s
}

// checkValidity refuses a certificate that isn't valid at now and logs
// one that expires within warnBefore.
func checkValidity(leaf *x509.Certificate, now time.Time) error {
	if leaf == nil {
		return errors.New("clustertls: certificate has no leaf")
	}
	if now.Before(leaf.NotBefore) {
		return fmt.Errorf("clustertls: certificate %q is not valid until %s", leaf.Subject.CommonName, leaf.NotBefore.Format(time.RFC3339))
	}
	if now.After(leaf.NotAfter) {
		return fmt.Errorf("clustertls: certificate %q expired %s; issue a new one with nucladbd cluster-certs", leaf.Subject.CommonName, leaf.NotAfter.Format(time.RFC3339))
	}
	if left := leaf.NotAfter.Sub(now); left < warnBefore {
		log.Printf("clustertls: certificate %q expires %s (%d days); replace the files and it is picked up without a restart",
			leaf.Subject.CommonName, leaf.NotAfter.Format(time.RFC3339), int(left.Hours()/24))
	}
	return nil
}

// Config is Load for a certificate and CA pool already in memory.
func Config(cert tls.Certificate, ca *x509.CertPool) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      ca,
		ClientCAs:    ca,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}
}

// DialOption dials other nodes' gRPC API with cfg, presenting this
// node's certificate.
func DialOption(cfg *tls.Config) grpc.DialOption {
	return grpc.WithTransportCredentials(credentials.NewTLS(cfg))
}
