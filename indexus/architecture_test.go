package indexus

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestArchitectureTreeIsNotOwner(t *testing.T) {
	src, err := os.ReadFile("tree.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "tree.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	banned := map[string]bool{"Owner": true, "WhereToWrite": true, "TargetNode": true}
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name == nil {
			continue
		}
		if banned[fn.Name.Name] {
			t.Fatalf("tree.go defines %s; owner lives in internal/protocol", fn.Name.Name)
		}
	}
}

func TestArchitectureNoSecondOwnerLaw(t *testing.T) {
	banned := []string{"func StaticOwner", "type VSet", "NewVSet", "XORBytes("}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || e.Name() == "architecture_test.go" {
			continue
		}
		src, err := os.ReadFile(e.Name())
		if err != nil {
			t.Fatal(err)
		}
		text := string(src)
		for _, name := range banned {
			if strings.Contains(text, name) {
				t.Fatalf("%s still mentions %s", e.Name(), name)
			}
		}
		if strings.Contains(text, ".Active =") {
			t.Fatalf("%s assigns V_active", e.Name())
		}
	}
}

func TestArchitectureW1NotCalledFromNode(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || name == "protocol_export.go" {
			continue
		}
		src, err := os.ReadFile(filepath.Clean(name))
		if err != nil {
			t.Fatal(err)
		}
		text := string(src)
		for _, call := range []string{"PlanSkeletonRefine(", "PlanSkeletonMerge(", "PlanBalloon("} {
			if strings.Contains(text, call) {
				t.Fatalf("%s calls %s", name, call)
			}
		}
	}
}
