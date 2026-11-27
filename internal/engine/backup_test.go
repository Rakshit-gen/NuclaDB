package engine

import (
	"archive/tar"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestBackupRestore(t *testing.T) {
	cfg := testStoreConfig()
	s, err := OpenStore(t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateTenant("acme", Quota{MaxVectors: 50}); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if err := s.Insert("acme", uint64(i), []float32{float32(i), 1, 0, 0}, map[string]string{"n": "x"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Insert("", 7, []float32{1, 2, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := s.Backup(&buf); err != nil {
		t.Fatal(err)
	}
	// Writes after the backup must not show up in the restore.
	if err := s.Insert("acme", 99, []float32{9, 9, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}
	s.Close()

	dst := t.TempDir()
	tr := tar.NewReader(&buf)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dst, hdr.Name)
		os.MkdirAll(filepath.Dir(path), 0o755)
		b, _ := io.ReadAll(tr)
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	r, err := OpenStore(dst, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	st, err := r.Stats("acme")
	if err != nil {
		t.Fatal(err)
	}
	if st.VectorCount != 20 || st.Quota.MaxVectors != 50 {
		t.Fatalf("acme restored with %d vectors, quota %d", st.VectorCount, st.Quota.MaxVectors)
	}
	if _, md, err := r.Get("acme", 3); err != nil || md["n"] != "x" {
		t.Fatalf("get 3: %v %v", md, err)
	}
	if _, _, err := r.Get("", 7); err != nil {
		t.Fatalf("default tenant: %v", err)
	}
	if err := r.Insert("acme", 100, []float32{1, 1, 0, 0}, nil); err != nil {
		t.Fatalf("write after restore: %v", err)
	}
}
