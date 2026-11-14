package architecture

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestProductionDependencyBoundaries(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Clean(filepath.Join(filepath.Dir(file), "../.."))
	const module = "github.com/indexus/go-indexus-core/"
	allowed := map[string][]string{
		"internal/tree":     {},
		"internal/protocol": {"internal/tree"},
		"internal/causal":   {"internal/tree", "internal/protocol"},
		"internal/zonelog":  {},
		"internal/storage":  {"internal/tree", "internal/protocol", "internal/causal", "internal/zonelog", "internal/prep"},
		"internal/mesh":     {"internal/tree", "internal/protocol", "internal/causal", "internal/storage"},
		"internal/auth":     {},
		// The bulk file a publisher hands a node: a format, no store.
		"internal/prep": {"internal/tree"},
		"indexus":       {"internal/tree", "internal/protocol", "internal/causal", "internal/storage", "internal/mesh", "internal/auth"},
	}
	// Offline tools may open a stopped database directly. They are not
	// shipped, so no production package may depend on them.
	tools := []string{"internal/tree", "internal/protocol", "internal/causal", "internal/storage", "internal/prep"}
	// Shipped binaries reach the node through the facade and the adapters.
	commandForbidden := []string{"internal/mesh", "internal/causal", "internal/storage", "internal/protocol", "internal/tree"}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != root && strings.HasPrefix(entry.Name(), ".") {
				return filepath.SkipDir
			}
			// A nested module (gateway/) is not linked into this one.
			if _, err := os.Stat(filepath.Join(path, "go.mod")); path != root && err == nil {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		relative = filepath.ToSlash(relative)
		layer := filepath.ToSlash(filepath.Dir(relative))
		imports, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, item := range imports.Imports {
			name, err := strconv.Unquote(item.Path.Value)
			if err != nil {
				return err
			}
			// tools/localdata reads the records of nodes from before zonelog
			// out of their bbolt file (export_bolt.go), and nothing else.
			legacyExport := relative == "tools/localdata/export_bolt.go" || relative == "tools/localdata/export_bolt_test.go"
			if name == "go.etcd.io/bbolt" && layer != "internal/storage" && !legacyExport {
				t.Errorf("%s: durable database access belongs to internal/storage", relative)
			}
			// The module heads for no external dependency: bbolt (old
			// stores, storage only) is the last one left.
			if external := strings.Contains(strings.Split(name, "/")[0], "."); external && !strings.HasPrefix(name, module) && name != "go.etcd.io/bbolt" {
				t.Errorf("%s: external dependency %s (the HTTP/3 edge lives in the gateway module)", relative, name)
			}
			isTool := strings.HasPrefix(layer, "tools/")
			if !isTool && strings.HasPrefix(name, module+"tools/") {
				t.Errorf("%s: production code imports the tool %s", relative, strings.TrimPrefix(name, module))
			}
			if strings.HasPrefix(layer, "cmd/") {
				for _, forbidden := range commandForbidden {
					if name == module+forbidden {
						t.Errorf("%s: a shipped binary imports %s instead of the facade", relative, forbidden)
					}
				}
			}
			dependencies, checked := allowed[layer]
			if isTool {
				dependencies, checked = tools, true
			}
			if !checked {
				continue
			}
			if strings.HasPrefix(name, module) {
				dependency := strings.TrimPrefix(name, module)
				found := false
				for _, permit := range dependencies {
					if dependency == permit {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("%s: dependency %s crosses the %s boundary", relative, dependency, layer)
				}
			}
			// The address algebra is the contract shared with the JS client:
			// the standard library only.
			if layer == "internal/tree" && strings.Contains(strings.Split(name, "/")[0], ".") {
				t.Errorf("%s: internal/tree depends only on the standard library, not %s", relative, name)
			}
			if layer == "internal/tree" || layer == "internal/protocol" || layer == "internal/causal" {
				if name == "os" || name == "syscall" || name == "database/sql" || strings.HasPrefix(name, "os/") || name == "net" || strings.HasPrefix(name, "net/") {
					t.Errorf("%s: pure protocol facts cannot depend on external IO (%s)", relative, name)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
