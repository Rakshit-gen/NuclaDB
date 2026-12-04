package main

import (
	"flag"
	"io"
	"strings"
	"testing"
)

func TestStrayArgumentIsRefused(t *testing.T) {
	parse := func(args ...string) error {
		fs := flag.NewFlagSet("nucladbd", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		fs.Bool("require-tenant", false, "")
		fs.String("api-keys", "", "")
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		return noArgs(fs)
	}
	if err := parse("-require-tenant=true", "-api-keys", "keys.json"); err != nil {
		t.Fatal(err)
	}
	// Parsing stops at "true", which would drop -api-keys.
	if err := parse("-require-tenant", "true", "-api-keys", "keys.json"); err == nil || !strings.Contains(err.Error(), `"true"`) {
		t.Fatalf("want an error naming the argument, got %v", err)
	}
	_, err := clusterCommand([]string{"cluster-certs", "-dir", t.TempDir(), "-name", "n1", "-hosts", "127.0.0.1", "10.0.0.1"})
	if err == nil || !strings.Contains(err.Error(), `"10.0.0.1"`) {
		t.Fatalf("want an error naming the argument, got %v", err)
	}
}
