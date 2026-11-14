package storage

import (
	"archive/tar"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/indexus/go-indexus-core/internal/prep"
	bolt "go.etcd.io/bbolt"
)

// PackBatch writes a batch directory as a tar stream: manifest.json, then
// the parts in manifest order, then zones.ixp when there is one.
func PackBatch(w io.Writer, dir string) error {
	m, err := prep.ReadManifest(dir)
	if err != nil {
		return err
	}
	tw := tar.NewWriter(w)
	for _, name := range batchFiles(m) {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		info, err := f.Stat()
		if err == nil {
			err = tw.WriteHeader(&tar.Header{Name: name, Mode: 0o600, Size: info.Size(), ModTime: info.ModTime()})
		}
		if err == nil {
			_, err = io.Copy(tw, f)
		}
		f.Close()
		if err != nil {
			return err
		}
	}
	return tw.Close()
}

func batchFiles(m prep.Manifest) []string {
	names := []string{"manifest.json"}
	for _, p := range m.Parts {
		names = append(names, p.File)
	}
	if m.Zones != nil {
		names = append(names, m.Zones.File)
	}
	return names
}

// IngestBulkStream installs a batch sent as a tar stream (PackBatch). Its
// files are spooled beside the store, checked while IngestBulk reads them,
// then removed. A batch already installed is answered after its manifest.
func (s *Store) IngestBulkStream(ctx context.Context, body io.Reader, replace bool) (BulkResult, error) {
	if s.engine != EngineZonelog {
		return BulkResult{}, ErrBulkEngine
	}
	dir, err := os.MkdirTemp(filepath.Dir(s.db.Path()), filepath.Base(s.db.Path())+spoolSuffix)
	if err != nil {
		return BulkResult{}, err
	}
	defer os.RemoveAll(dir)
	var known BulkResult
	err = unpackBatch(body, dir, func(m prep.Manifest) (bool, error) {
		err := s.db.View(func(tx *bolt.Tx) error {
			if raw := bulkReceipt(tx, BatchKey(m)); raw != nil {
				known.Already = true
				return json.Unmarshal(raw, &known.BulkReceipt)
			}
			return nil
		})
		return known.Already, err
	})
	if err != nil {
		return BulkResult{}, fmt.Errorf("%w: %v", ErrBulkInvalid, err)
	}
	if known.Already {
		return known, nil
	}
	return s.IngestBulk(ctx, dir, replace)
}

// unpackBatch reads a tar stream of a batch into dir. After the manifest,
// known may stop it there. Only the files the manifest names are taken, each
// once, with the size it says; their content is checked when it is read.
func unpackBatch(r io.Reader, dir string, known func(prep.Manifest) (bool, error)) error {
	tr := tar.NewReader(r)
	h, err := tr.Next()
	if err != nil || h.Name != "manifest.json" || h.Size > 16<<20 {
		return errors.Join(err, errors.New("the stream does not start with manifest.json"))
	}
	raw, err := io.ReadAll(tr)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, h.Name), raw, 0o600); err != nil {
		return err
	}
	m, err := prep.ReadManifest(dir)
	if err != nil {
		return err
	}
	if stop, err := known(m); stop || err != nil {
		return err
	}
	sizes := map[string]int64{}
	for _, p := range m.Parts {
		sizes[p.File] = int64(p.Bytes)
	}
	if m.Zones != nil {
		sizes[m.Zones.File] = -1
	}
	for _, name := range batchFiles(m)[1:] {
		if name != filepath.Base(name) || name == "." || name == ".." || name == "manifest.json" {
			return fmt.Errorf("the manifest names %q", name)
		}
		h, err := tr.Next()
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if h.Name != name || sizes[name] >= 0 && h.Size != sizes[name] {
			return fmt.Errorf("%q (%d bytes) where %s was expected", h.Name, h.Size, name)
		}
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		_, err = io.Copy(f, tr)
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	return nil
}

// spoolSuffix names the directories of batches being received; Open removes
// what a crash left of them.
const spoolSuffix = ".bulk-"

func removeSpools(path string) error {
	spools, err := filepath.Glob(path + spoolSuffix + "*")
	for _, dir := range spools {
		err = errors.Join(err, os.RemoveAll(dir))
	}
	return err
}
