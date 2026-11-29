package main

import (
	"encoding/json"
	"strings"
	"testing"

	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

func TestVectorJSONHasEveryField(t *testing.T) {
	b, err := json.Marshal(vectorJSON(&pb.Vector{
		Id: "a", Values: []float32{1},
		Text:         "raft",
		Sparse:       &pb.SparseVector{Indices: []uint32{3}, Values: []float32{2}},
		NamedVectors: map[string]*pb.DenseVector{"title": {Values: []float32{0.5}}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"text":"raft"`, `"sparse":{"indices":[3],"values":[2]}`, `"named_vectors":{"title":[0.5]}`} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("%s lacks %s", b, want)
		}
	}
	if b, _ := json.Marshal(vectorJSON(&pb.Vector{Id: "b"})); strings.Contains(string(b), "text") {
		t.Fatalf("unset fields shown: %s", b)
	}
}
