package bulk

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// ErrKnown stops Unpack after the manifest: the receiver has the batch.
var ErrKnown = errors.New("bulk: batch already installed")

// Pack writes a batch directory as a tar stream: manifest, rows, payloads.
func Pack(w io.Writer, dir string) error {
	tw := tar.NewWriter(w)
	for _, name := range []string{ManifestFile, RowsFile, PayloadFile} {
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

// Unpack reads a tar stream of a batch into dir. After the manifest it asks
// accept, which may refuse the batch or return ErrKnown to stop there. The
// files are checked when they are read (OpenDir), not here.
func Unpack(r io.Reader, dir string, accept func(Manifest) error) (Manifest, error) {
	var m Manifest
	tr := tar.NewReader(r)
	for i, name := range []string{ManifestFile, RowsFile, PayloadFile} {
		h, err := tr.Next()
		if err != nil {
			return m, fmt.Errorf("bulk: stream: %w", err)
		}
		if h.Name != name || h.Size < 0 || i == 0 && h.Size > 1<<20 {
			return m, fmt.Errorf("bulk: stream: %q where %s was expected", h.Name, name)
		}
		if i == 0 {
			raw, err := io.ReadAll(tr)
			if err != nil {
				return m, err
			}
			if m, err = ParseManifest(raw); err != nil {
				return m, err
			}
			if h.Size != int64(len(raw)) {
				return m, fmt.Errorf("bulk: stream: short manifest")
			}
			if err := accept(m); err != nil {
				return m, err
			}
			if err := os.WriteFile(filepath.Join(dir, name), raw, 0o600); err != nil {
				return m, err
			}
			continue
		}
		if want := []int64{0, m.RowsBytes, m.PayloadBytes}[i]; h.Size != want {
			return m, fmt.Errorf("bulk: stream: %s has %d bytes, the manifest says %d", name, h.Size, want)
		}
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			return m, err
		}
		_, err = io.Copy(f, tr)
		if err = errors.Join(err, f.Close()); err != nil {
			return m, err
		}
	}
	return m, nil
}
