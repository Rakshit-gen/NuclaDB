package main

import (
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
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

func TestReadItemsVectorField(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	items, err := readItems(write("a.jsonl", `{"id":"1","vector":[1,2]}`+"\n"+`{"id":"2","values":[3,4]}`))
	if err != nil || len(items) != 2 || items[0].Values[1] != 2 || items[1].Values[0] != 3 {
		t.Fatalf("items %+v, err %v", items, err)
	}
	if _, err := readItems(write("b.json", `[{"id":"1","vec":[1,2]}]`)); err == nil || !strings.Contains(err.Error(), "no vector") {
		t.Fatalf("want a no-vector error, got %v", err)
	}
}
