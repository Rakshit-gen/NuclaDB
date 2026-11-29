package engine

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// Backup writes every tenant to w as a tar archive while the store keeps
// serving. Each tenant is snapshotted first and archived as that snapshot,
// so the archive holds every write confirmed before its tenant was reached.
// Extracting it into an empty directory and starting a server there
// restores it.
func (s *Store) Backup(w io.Writer) error {
	s.mu.RLock()
	ids := make([]string, 0, len(s.tenants))
	for id := range s.tenants {
		ids = append(ids, id)
	}
	s.mu.RUnlock()
	slices.Sort(ids)

	tw := tar.NewWriter(w)
	prefixes := make(map[string]uint64, len(ids))
	for _, id := range ids {
		seq, err := s.backupTenant(tw, id)
		if errors.Is(err, ErrTenantNotFound) {
			continue // deleted since the list was taken
		}
		if err != nil {
			return err
		}
		prefixes[id] = seq
	}
	keys, err := os.ReadFile(filepath.Join(s.rootDir, "api_keys.json"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil {
		if err := writeBackupEntry(tw, "api_keys.json", keys); err != nil {
			return err
		}
	}
	manifest, err := json.Marshal(struct {
		Version         int               `json:"version"`
		Scope           string            `json:"scope"`
		TenantSequences map[string]uint64 `json:"tenant_sequences"`
		IssuedKeys      bool              `json:"issued_keys"`
	}{1, "tenant-snapshots", prefixes, keys != nil})
	if err != nil {
		return err
	}
	if err := writeBackupEntry(tw, "backup-manifest.json", manifest); err != nil {
		return err
	}
	return tw.Close()
}

func writeBackupEntry(tw *tar.Writer, name string, data []byte) error {
	if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: int64(len(data))}); err != nil {
		return err
	}
	_, err := io.Copy(tw, bytes.NewReader(data))
	return err
}

func (s *Store) backupTenant(tw *tar.Writer, id string) (uint64, error) {
	t, err := s.acquire(id)
	if err != nil {
		return 0, err
	}
	defer t.use.RUnlock()
	snap, meta, seq, err := t.engine.OpenSnapshot()
	if err != nil {
		return 0, err
	}
	defer snap.Close()
	defer meta.Close()
	dir := filepath.Join(s.rootDir, id)
	for _, f := range []struct {
		name string
		file *os.File
	}{{snapshotFile, snap}, {metadataFile, meta}, {indexFile, nil}, {quotaFile, nil}} {
		file := f.file
		if file == nil {
			if file, err = os.Open(filepath.Join(dir, f.name)); errors.Is(err, os.ErrNotExist) {
				continue
			} else if err != nil {
				return 0, err
			}
			defer file.Close()
		}
		st, err := file.Stat()
		if err != nil {
			return 0, err
		}
		hdr := &tar.Header{Name: id + "/" + f.name, Mode: 0o644, Size: st.Size(), ModTime: time.Now()}
		if err := tw.WriteHeader(hdr); err != nil {
			return 0, err
		}
		if _, err := io.Copy(tw, io.NewSectionReader(file, 0, st.Size())); err != nil {
			return 0, err
		}
	}
	return seq, nil
}
