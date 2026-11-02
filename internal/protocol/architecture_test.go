package protocol

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestArchitectureImports(t *testing.T) {
	forbidden := []string{
		"github.com/indexus/go-indexus-core/internal/adapter/peer",
		"github.com/indexus/go-indexus-core/internal/adapter/http",
		"github.com/indexus/go-indexus-core/internal/adapter/storage",
		"github.com/indexus/go-indexus-core/internal/adapter/issuer",
		"github.com/indexus/go-indexus-core/internal/adapter/auth",
		"github.com/indexus/go-indexus-core/internal/adapter/observability",
	}
	err := filepath.Walk(".", func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, src, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if p == "github.com/indexus/go-indexus-core/indexus" {
				t.Fatalf("%s imports the root indexus package", path)
			}
			for _, bad := range forbidden {
				if p == bad || strings.HasPrefix(p, bad+"/") {
					t.Fatalf("%s imports %s", path, p)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestArchitectureIdentities(t *testing.T) {
	vnode := typeSpec(t, "topology.go", "VNodeID")
	if vnode.Assign == 0 {
		t.Fatal("VNodeID must stay an alias of ID, not a second integer space")
	}
	id, ok := vnode.Type.(*ast.Ident)
	if !ok || id.Name != "ID" {
		t.Fatal("VNodeID must alias ID")
	}
	machine := typeSpec(t, "capacity.go", "MachineID")
	if machine.Assign != 0 {
		t.Fatal("MachineID must be a defined type, not an alias of string")
	}
	host, ok := machine.Type.(*ast.Ident)
	if !ok || host.Name != "string" {
		t.Fatal("MachineID underlying type must be string")
	}

	var v VNodeID
	var idVal ID = v
	if idVal != v {
		t.Fatal("VNodeID and ID diverged")
	}
	var m MachineID = "host"
	if string(m) != "host" {
		t.Fatal("MachineID conversion")
	}
}

func TestArchitectureCodecIsNotGeometry(t *testing.T) {
	src, err := os.ReadFile("codec.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "codec.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	banned := map[string]bool{"Owner": true, "StaticOwner": true, "XOR": true, "CommonPrefixLen": true, "LCP": true}
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name == nil {
			continue
		}
		if banned[fn.Name.Name] {
			t.Fatalf("codec.go defines %s; geometry belongs in id.go", fn.Name.Name)
		}
	}
}

func TestArchitectureActiveOnlyInTopology(t *testing.T) {
	err := filepath.Walk(".", func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		if filepath.Base(path) == "topology.go" {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.Contains(string(src), ".Active =") {
			t.Fatalf("%s assigns V_active; only topology.go may", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestArchitectureNoHistoricalGeometry(t *testing.T) {
	banned := []string{"func StaticOwner", "type VSet", "NewVSet", "XORBytes("}
	err := filepath.Walk(".", func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(path, ".go") || filepath.Base(path) == "architecture_test.go" {
			return err
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := string(src)
		for _, name := range banned {
			if strings.Contains(text, name) {
				t.Fatalf("%s still mentions %s", path, name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestArchitectureW1Unwired(t *testing.T) {
	if _, err := PlanSkeletonRefine(HotInput{}); err != ErrNotWired {
		t.Fatal("W1 refine is wired")
	}
	if _, err := PlanSkeletonMerge(HotInput{}); err != ErrNotWired {
		t.Fatal("W1 merge is wired")
	}
}

func typeSpec(t *testing.T, file, name string) *ast.TypeSpec {
	t.Helper()
	src, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, file, src, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, decl := range f.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.TYPE {
			continue
		}
		for _, spec := range gen.Specs {
			ts := spec.(*ast.TypeSpec)
			if ts.Name.Name == name {
				return ts
			}
		}
	}
	t.Fatalf("%s has no type %s", file, name)
	return nil
}

// ARCH-3: adapters do not import the correctness kernel.
// ARCH-5: adapters do not define Owner.
func TestARCH_AdaptersAreTransport(t *testing.T) {
	root := filepath.Clean(filepath.Join("..", "..", "internal", "adapter"))
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, src, 0)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if p == "github.com/indexus/go-indexus-core/internal/protocol" || strings.HasPrefix(p, "github.com/indexus/go-indexus-core/internal/protocol/") {
				t.Fatalf("%s imports protocol", path)
			}
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if ok && fn.Name != nil && (fn.Name.Name == "Owner" || fn.Name.Name == "ValidatePlan" || fn.Name.Name == "PlanHotSplit") {
				t.Fatalf("%s defines %s", path, fn.Name.Name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
