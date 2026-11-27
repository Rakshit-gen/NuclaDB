package engine

import (
	"archive/tar"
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
	for _, id := range ids {
		err := s.backupTenant(tw, id)
		if errors.Is(err, ErrTenantNotFound) {
			continue // deleted since the list was taken
		}
		if err != nil {
			return err
		}
	}
	return tw.Close()
}

func (s *Store) backupTenant(tw *tar.Writer, id string) error {
	t, err := s.acquire(id)
	if err != nil {
		return err
	}
	defer t.use.RUnlock()
	snap, meta, _, err := t.engine.OpenSnapshot()
	if err != nil {
		return err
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
				return err
			}
			defer file.Close()
		}
		st, err := file.Stat()
		if err != nil {
			return err
		}
		hdr := &tar.Header{Name: id + "/" + f.name, Mode: 0o644, Size: st.Size(), ModTime: time.Now()}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if _, err := io.Copy(tw, io.NewSectionReader(file, 0, st.Size())); err != nil {
			return err
		}
	}
	return nil
}
