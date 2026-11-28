package main

import (
	"flag"
	"slices"
	"testing"
)

func TestParseArgs(t *testing.T) {
	fs := flag.NewFlagSet("insert", flag.ContinueOnError)
	tenant := fs.String("tenant", "", "")
	pos := parseArgs(fs, []string{"7", "-0.5,1", "-tenant", "docs", "team=a"})
	if *tenant != "docs" || !slices.Equal(pos, []string{"7", "-0.5,1", "team=a"}) {
		t.Fatalf("tenant %q, positional %q", *tenant, pos)
	}
}

func TestParseVector(t *testing.T) {
	for _, s := range []string{"0.5,-1,2", "[0.5, -1, 2]", " 0.5 -1 2 "} {
		v, err := parseVector(s)
		if err != nil || !slices.Equal(v, []float32{0.5, -1, 2}) {
			t.Fatalf("%q: %v, %v", s, v, err)
		}
	}
	if _, err := parseVector("1,x"); err == nil {
		t.Fatal("want an error for a non-number")
	}
}

func TestSuggest(t *testing.T) {
	if s := suggest("serch"); len(s) == 0 || s[0] != "search" {
		t.Fatalf("serch: %v", s)
	}
	if s := suggest("ins"); !slices.Contains(s, "insert") {
		t.Fatalf("ins: %v", s)
	}
}
