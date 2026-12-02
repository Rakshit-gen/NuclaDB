package replication

import "net"

func listen() (net.Listener, error) { return net.Listen("tcp", "127.0.0.1:0") }
