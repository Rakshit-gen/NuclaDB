package raft

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/hashicorp/raft"
)

// NewTLSTransport is NewTCPTransport over mutual TLS: every connection,
// in and out, must present a certificate cfg trusts, so it may bind to
// any address. cfg needs Certificates, RootCAs and ClientCAs set and
// ClientAuth RequireAndVerifyClientCert (see clustertls.Load).
func NewTLSTransport(bindAddr string, cfg *tls.Config) (*raft.NetworkTransport, error) {
	if cfg == nil || cfg.ClientAuth != tls.RequireAndVerifyClientCert {
		return nil, errors.New("raft: TLS transport needs a config that requires client certificates")
	}
	ln, err := net.Listen("tcp", bindAddr)
	if err != nil {
		return nil, fmt.Errorf("raft: listen %s: %w", bindAddr, err)
	}
	return raft.NewNetworkTransport(&tlsStream{Listener: tls.NewListener(ln, cfg), cfg: cfg}, 3, 5*time.Second, io.Discard), nil
}

type tlsStream struct {
	net.Listener
	cfg *tls.Config
}

func (s *tlsStream) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return tls.DialWithDialer(&net.Dialer{Timeout: timeout}, "tcp", string(addr), s.cfg)
}
