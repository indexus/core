// Command localdata seeds an isolated local node from existing source exports.
// Large render blocks are real content records, not references to disk paths.
package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"syscall"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/storage"
)

type asset struct {
	Path string `json:"path"`
	File string `json:"file"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	dir := flag.String("dir", ".local/unified-experiences", "Persistent isolated data directory")
	records := flag.String("records", "", "NDJSON records; - reads stdin")
	assets := flag.String("assets", "", "JSON list of render block paths to store")
	seal := flag.Bool("seal", false, "Seal offline seed after successful import")
	name := flag.String("node", "AAAAAAAAAAAAAAAD", "Destination vnode name")
	cluster := flag.String("cluster", "indexus-unified-local", "Destination cluster identity")
	endpoint := flag.String("endpoint", "http://127.0.0.1:21030", "Destination holder endpoint")
	export := flag.String("export", "", "Export records from a stopped/offline database to stdout")
	flag.Parse()
	if *export != "" {
		counts, err := storage.ExportOfflineRecords(*export, os.Stdout)
		if err == nil {
			_ = json.NewEncoder(os.Stderr).Encode(counts)
		}
		return err
	}
	s, err := storage.OpenWithOptions(filepath.Join(*dir, "backup.causal.db"), *name, *cluster, 32<<30, storage.Options{PageSize: 4096, BatchWrites: true, BatchSize: 128, BatchDelay: 2 * time.Millisecond})
	if err != nil {
		return err
	}
	defer s.Close()
	holder, err := s.CausalHolder(*endpoint)
	if err != nil {
		return err
	}
	id, err := protocol.DecodeName(*name)
	if err != nil {
		return err
	}
	if err = s.InitCausal(protocol.VNodeDescriptor{Name: *name, ID: id}, causal.Genesis{Cluster: *cluster, Holder: holder}); err != nil {
		return err
	}
	var batch []storage.Record
	count := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if e := s.SeedLocalRecords(batch); e != nil {
			return e
		}
		count += len(batch)
		batch = nil
		if count%5000 < 512 {
			fmt.Fprintf(os.Stderr, "stored %d records\n", count)
		}
		return nil
	}
	enqueue := func(r storage.Record) error {
		if len(batch) == 0 {
			var st syscall.Statfs_t
			if e := syscall.Statfs(*dir, &st); e != nil {
				return e
			}
			if uint64(st.Bavail)*uint64(st.Bsize) < 1536<<20 {
				return fmt.Errorf("disk guard: less than 1.5 GiB free")
			}
		}
		batch = append(batch, r)
		if len(batch) >= 256 {
			return flush()
		}
		return nil
	}
	var input io.Reader = os.Stdin
	if *records != "" {
		if *records != "-" {
			f, e := os.Open(*records)
			if e != nil {
				return e
			}
			defer f.Close()
			input = f
		}
		scan := bufio.NewScanner(input)
		scan.Buffer(make([]byte, 65536), 4<<20)
		for scan.Scan() {
			var r storage.Record
			if err = json.Unmarshal(scan.Bytes(), &r); err != nil {
				break
			}
			if err = enqueue(r); err != nil {
				break
			}
		}
		if err == nil {
			err = scan.Err()
		}
	}
	if err == nil && *assets != "" {
		var files []asset
		raw, e := os.ReadFile(*assets)
		if e != nil {
			err = e
		} else {
			err = json.Unmarshal(raw, &files)
		}
		for i, f := range files {
			if err != nil {
				break
			}
			var raw []byte
			raw, err = os.ReadFile(f.File)
			if err != nil {
				break
			}
			hash := sha256.Sum256(raw)
			var compressed bytes.Buffer
			w, _ := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
			_, err = w.Write(raw)
			if err == nil {
				err = w.Close()
			}
			if err != nil {
				break
			}
			keyHash := sha256.Sum256([]byte(f.Path))
			location := protocol.BASE64.Encode(keyHash[:12])
			payload := compressed.Bytes()
			parts := (len(payload) + (256 << 10) - 1) / (256 << 10)
			if parts == 0 {
				parts = 1
			}
			for part := 0; part < parts; part++ {
				end := min(len(payload), (part+1)*(256<<10))
				body := map[string]any{"path": f.Path, "encoding": "gzip-base64", "sha256": fmt.Sprintf("%x", hash), "bytes": len(raw), "part": part, "parts": parts, "data": base64.StdEncoding.EncodeToString(payload[part*(256<<10) : end])}
				p, e := json.Marshal(body)
				if e != nil {
					err = e
					break
				}
				err = enqueue(storage.Record{Collection: "LocalAssetData01", Location: location, ID: fmt.Sprintf("part%05d", part), Metrics: []float64{float64(end - part*(256<<10))}, Payload: p})
				if err != nil {
					break
				}
			}
			if i%500 == 0 {
				fmt.Fprintf(os.Stderr, "assets %d/%d %s\n", i, len(files), f.Path)
			}
		}
	}
	if err != nil {
		return err
	}
	if err = flush(); err != nil {
		return err
	}
	if *seal {
		if err = s.SealLocalSeed(); err != nil {
			return err
		}
	}
	fmt.Printf("seed complete: %d records\n", count)
	return nil
}
