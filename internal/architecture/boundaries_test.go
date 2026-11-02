package architecture

import (
	"go/parser"
	"go/token"
	"io/fs"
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
		"internal/protocol": {},
		"internal/causal":   {"internal/protocol"},
		"internal/cluster":  {"internal/protocol", "internal/causal"},
		"internal/mesh":     {"internal/protocol", "internal/causal", "internal/cluster"},
		"internal/auth":     {},
		"indexus":           {"internal/protocol", "internal/causal", "internal/cluster", "internal/mesh", "internal/auth"},
	}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path != root && strings.HasPrefix(entry.Name(), ".") {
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
			if name == "go.etcd.io/bbolt" && layer != "internal/cluster" {
				t.Errorf("%s: durable database access belongs to internal/cluster", relative)
			}
			dependencies, checked := allowed[layer]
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
			if layer == "internal/protocol" || layer == "internal/causal" {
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
