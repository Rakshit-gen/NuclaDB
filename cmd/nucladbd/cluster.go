package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/cluster/clustertls"
	"github.com/Rakshit-gen/nucladb/internal/cluster/member"
	"github.com/Rakshit-gen/nucladb/internal/cluster/replication"
)

// clusterCommand runs "nucladbd cluster-certs" or "nucladbd cluster-leave"
// and reports whether args named one.
func clusterCommand(args []string) (bool, error) {
	if len(args) == 0 {
		return false, nil
	}
	switch args[0] {
	case "cluster-certs":
		return true, clusterCerts(args[1:])
	case "cluster-leave":
		return true, clusterLeave(args[1:])
	}
	return false, nil
}

// clusterCerts issues a node certificate signed by the cluster CA in dir,
// creating the CA on first use.
func clusterCerts(args []string) error {
	fl := flag.NewFlagSet("cluster-certs", flag.ExitOnError)
	dir := fl.String("dir", "./cluster-certs", "directory holding ca.pem and ca-key.pem; node files are written here too")
	name := fl.String("name", "", "node id; writes <name>.pem and <name>-key.pem")
	hosts := fl.String("hosts", "", "comma-separated IPs and DNS names other nodes and clients reach this node at")
	days := fl.Int("days", 365, "how long the certificate is valid")
	_ = fl.Parse(args)
	if err := noArgs(fl); err != nil {
		return err
	}
	if *name == "" || *hosts == "" || *days < 1 {
		return errors.New("cluster-certs needs -name and -hosts")
	}
	validFor := time.Duration(*days) * 24 * time.Hour
	if err := os.MkdirAll(*dir, 0o700); err != nil {
		return err
	}
	caCert, caKey := filepath.Join(*dir, "ca.pem"), filepath.Join(*dir, "ca-key.pem")
	var ca *clustertls.CA
	certPEM, err := os.ReadFile(caCert)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		// The CA outlives the node certificates it signs.
		if ca, err = clustertls.NewCA(10 * validFor); err != nil {
			return err
		}
		key, err := ca.KeyPEM()
		if err != nil {
			return err
		}
		if err := os.WriteFile(caKey, key, 0o600); err != nil {
			return err
		}
		if err := os.WriteFile(caCert, ca.CertPEM(), 0o644); err != nil {
			return err
		}
		fmt.Printf("created a cluster CA in %s; keep ca-key.pem off the nodes\n", *dir)
	case err != nil:
		return err
	default:
		key, err := os.ReadFile(caKey)
		if err != nil {
			return err
		}
		if ca, err = clustertls.LoadCA(certPEM, key); err != nil {
			return err
		}
	}
	_, cert, key, err := ca.Issue(*name, strings.Split(*hosts, ","), validFor)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(*dir, *name+"-key.pem"), key, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(*dir, *name+".pem"), cert, 0o644); err != nil {
		return err
	}
	fmt.Printf("wrote %s.pem and %s-key.pem; give each node its pair and ca.pem\n", *name, *name)
	return nil
}

// clusterLeave asks the cluster to move a node's shards away and remove
// it.
func clusterLeave(args []string) error {
	fl := flag.NewFlagSet("cluster-leave", flag.ExitOnError)
	node := fl.String("node", "", "id of the node that leaves")
	addr := fl.String("addr", "", "replication address of any running member")
	cert := fl.String("cluster-cert", "", "a node certificate signed by the cluster CA")
	key := fl.String("cluster-key", "", "its private key")
	caFile := fl.String("cluster-ca", "", "the cluster CA certificate")
	_ = fl.Parse(args)
	if err := noArgs(fl); err != nil {
		return err
	}
	if *node == "" || *addr == "" {
		return errors.New("cluster-leave needs -node and -addr")
	}
	var client replication.Client
	if *cert != "" {
		cfg, err := clustertls.Load(*cert, *key, *caFile)
		if err != nil {
			return err
		}
		client.TLS = cfg
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := member.RequestLeave(ctx, client, *addr, *node); err != nil {
		return err
	}
	fmt.Printf("%s is leaving: its shards move to the other nodes, then it's removed. Stop it once it logs that it left.\n", *node)
	return nil
}
