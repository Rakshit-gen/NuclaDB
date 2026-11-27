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
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

var errNoPEM = errors.New("clustertls: no PEM block")

// Load reads a node certificate and key and the CA that signs every
// node's certificate. The result works on both ends of a connection.
func Load(certFile, keyFile, caFile string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("clustertls: %w", err)
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("clustertls: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("clustertls: no certificates in " + caFile)
	}
	return Config(cert, pool), nil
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
