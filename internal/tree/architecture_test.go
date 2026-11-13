package tree

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"testing"
)

// The peer registry is a route to owners, never a second owner law.
func TestArchitectureTrieIsNotOwner(t *testing.T) {
	src, err := os.ReadFile("trie.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "trie.go", src, 0)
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
			t.Fatalf("trie.go defines %s; the owner is View.Owner", fn.Name.Name)
		}
	}
}
