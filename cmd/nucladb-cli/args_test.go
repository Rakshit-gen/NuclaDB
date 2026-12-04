package main

import (
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

func TestConnFailureOnlyForConnections(t *testing.T) {
	dial := status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: dial tcp 127.0.0.1:1: connect: connection refused"`)
	shard := status.Error(codes.Unavailable, "shard 2 has no reachable leader (this node doesn't lead shard 2); a write may or may not have been applied, and retrying it is safe")
	if !connFailure(dial) {
		t.Error("dial failure not recognized")
	}
	if connFailure(shard) {
		t.Error("a server's Unavailable answer was treated as a connection failure")
	}
}

func TestCLIFiltersKeepsEveryFilter(t *testing.T) {
	f, err := cliFilters(kvFlags{"tags=a", "tags=b", "year:=2024"}, kvFlags{"year:gte:2020"})
	if err != nil || len(f) != 4 || f[0].GetValue() != "a" || f[1].GetValue() != "b" || f[2].GetKey() != "year" || f[2].GetValue() != "2024" {
		t.Fatalf("filters %v, err %v", f, err)
	}
	if f, err := cliFilters(kvFlags{"draft"}, kvFlags{"year:lt:2024"}); err == nil {
		t.Fatalf("a -filter without = was dropped, leaving %v", f)
	}
	if md, err := parseKV([]string{"title"}); err == nil {
		t.Fatalf("a -meta without = was dropped, leaving %v", md)
	}
}

func TestOneArgRefusesMore(t *testing.T) {
	if v, err := oneArg("", []string{"1"}); err != nil || v != "1" {
		t.Fatalf("got %q, %v", v, err)
	}
	if v, err := oneArg("1", nil); err != nil || v != "1" {
		t.Fatalf("got %q, %v", v, err)
	}
	if _, err := oneArg("", []string{"1", "2"}); err == nil {
		t.Fatal("a second argument was ignored")
	}
	if _, err := oneArg("1", []string{"2"}); err == nil {
		t.Fatal("an argument next to -id was ignored")
	}
}

func TestImportKeepsEveryField(t *testing.T) {
	p := filepath.Join(t.TempDir(), "a.jsonl")
	line := `{"id":"1","vector":[1,2],"text":"raft","sparse":{"indices":[3],"values":[0.5]},"named_vectors":{"title":[4,5]}}`
	if err := os.WriteFile(p, []byte(line), 0o600); err != nil {
		t.Fatal(err)
	}
	items, err := readItems(p)
	if err != nil {
		t.Fatal(err)
	}
	v := items[0].pb("docs")
	if v.GetTenantId() != "docs" || v.GetText() != "raft" || v.GetSparse().GetIndices()[0] != 3 ||
		v.GetSparse().GetValues()[0] != 0.5 || !slices.Equal(v.GetNamedVectors()["title"].GetValues(), []float32{4, 5}) {
		t.Fatalf("import lost a field: %v", v)
	}
}
