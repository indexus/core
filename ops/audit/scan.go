// Command scan walks the Go tree with go/ast and prints a JSON map for
// ops/audit/scan.py. It does not modify the repository.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

type report struct {
	Packages    []pkgInfo   `json:"packages"`
	Symbols     []symbol    `json:"symbols"`
	Calls       []callEdge  `json:"calls"`
	StateWrites []hit       `json:"state_writes"`
	Errors      errorReport `json:"errors"`
	Logs        []logHit    `json:"logs"`
	Tests       []testFn    `json:"tests"`
	Legacy      []hit       `json:"legacy"`
	Interfaces  []ifaceInfo `json:"interfaces"`
	Files       []fileInfo  `json:"files"`
}

type pkgInfo struct {
	Path         string   `json:"path"`
	Name         string   `json:"name"`
	RoleComment  string   `json:"role_comment"`
	Imports      []string `json:"imports"`
	Files        []string `json:"files"`
	ProdLOC      int      `json:"prod_loc"`
	TestLOC      int      `json:"test_loc"`
	Exports      []string `json:"exports"`
	ExportFuncs  int      `json:"export_funcs"`
	ExportTypes  int      `json:"export_types"`
	ExportMeths  int      `json:"export_methods"`
	ExportFields int      `json:"export_fields"`
}

type symbol struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Package     string   `json:"package"`
	File        string   `json:"file"`
	Line        int      `json:"line"`
	EndLine     int      `json:"end_line"`
	LOC         int      `json:"loc"`
	Nesting     int      `json:"nesting"`
	Branches    int      `json:"branches"`
	Params      int      `json:"params"`
	CalleeCount int      `json:"callee_count"`
	Callees     []string `json:"callees"`
	Exported    bool     `json:"exported"`
	Test        bool     `json:"test"`
	Method      bool     `json:"method"`
	Receiver    string   `json:"receiver"`
	Class       string   `json:"class"`
	Review      []string `json:"review"`
	WritesState []string `json:"writes_state"`
	HasLog      bool     `json:"has_log"`
	HasIO       bool     `json:"has_io"`
}

type callEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
	File string `json:"file"`
	Line int    `json:"line"`
}

type hit struct {
	Kind    string `json:"kind"`
	File    string `json:"file"`
	Line    int    `json:"line"`
	Symbol  string `json:"symbol"`
	Snippet string `json:"snippet"`
	Class   string `json:"class,omitempty"`
}

type errorReport struct {
	Defined   []hit `json:"defined"`
	IsAs      []hit `json:"is_as"`
	TextMatch []hit `json:"text_match"`
	Ignored   []hit `json:"ignored"`
	Panics    []hit `json:"panics"`
}

type logHit struct {
	Level   string `json:"level"`
	Package string `json:"package"`
	File    string `json:"file"`
	Line    int    `json:"line"`
	Symbol  string `json:"symbol"`
	Message string `json:"message"`
}

type testFn struct {
	Name    string `json:"name"`
	Package string `json:"package"`
	File    string `json:"file"`
	Line    int    `json:"line"`
	Doc     string `json:"doc"`
}

type ifaceInfo struct {
	Name    string   `json:"name"`
	Package string   `json:"package"`
	File    string   `json:"file"`
	Line    int      `json:"line"`
	Methods int      `json:"methods"`
	List    []string `json:"list"`
}

type fileInfo struct {
	Path    string `json:"path"`
	Package string `json:"package"`
	Test    bool   `json:"test"`
	LOC     int    `json:"loc"`
}

var skipDir = map[string]bool{
	".git": true, ".local": true, "vendor": true, "testdata": true,
	"node_modules": true, ".terraform": true, "bin": true,
	"__pycache__": true, ".ssl": true, ".keys": true, "z_draft": true,
}

var stateWriteNames = map[string]bool{
	"CAS": true, "ReserveIncoming": true, "ReleaseReservation": true,
	"PromoteStaging": true, "Freeze": true, "CommitActivation": true,
	"insert": true, "deleteOp": true,
}

var legacyIdents = map[string]string{
	"StaticOwner":             "R2",
	"VSet":                    "R2",
	"NewVSet":                 "R2",
	"ownsLocation":            "R1",
	"delegatedCover":          "R1",
	"preferNearsForLoadSplit": "R2",
	"XORBytes":                "R2",
}

func main() {
	root := flag.String("root", ".", "repository root")
	out := flag.String("json", "", "write JSON to this path (stdout if empty)")
	flag.Parse()

	abs, err := filepath.Abs(*root)
	if err != nil {
		fail(err)
	}
	rep, err := scan(abs)
	if err != nil {
		fail(err)
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fail(err)
	}
	if *out == "" {
		os.Stdout.Write(data)
		os.Stdout.Write([]byte("\n"))
		return
	}
	if err := os.WriteFile(*out, data, 0o644); err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintf(os.Stderr, "scan: %v\n", err)
	os.Exit(1)
}

func scan(root string) (*report, error) {
	fset := token.NewFileSet()
	var files []*ast.File
	var paths []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if skipDir[name] || strings.HasPrefix(name, ".data") {
				return filepath.SkipDir
			}
			rel, _ := filepath.Rel(root, path)
			if rel == "ops/audit" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		f, err := parser.ParseFile(fset, path, src, parser.ParseComments)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		files = append(files, f)
		paths = append(paths, path)
		return nil
	})
	if err != nil {
		return nil, err
	}

	rep := &report{
		Packages:    []pkgInfo{},
		Symbols:     []symbol{},
		Calls:       []callEdge{},
		StateWrites: []hit{},
		Errors: errorReport{
			Defined:   []hit{},
			IsAs:      []hit{},
			TextMatch: []hit{},
			Ignored:   []hit{},
			Panics:    []hit{},
		},
		Logs:       []logHit{},
		Tests:      []testFn{},
		Legacy:     []hit{},
		Interfaces: []ifaceInfo{},
		Files:      []fileInfo{},
	}
	pkgFiles := map[string][]int{}
	for i := range files {
		rel, _ := filepath.Rel(root, paths[i])
		rel = filepath.ToSlash(rel)
		dir := filepath.ToSlash(filepath.Dir(rel))
		if dir == "." {
			dir = "(root)"
		}
		pkgFiles[dir] = append(pkgFiles[dir], i)

		loc := countLOC(string(mustRead(paths[i])))
		test := strings.HasSuffix(rel, "_test.go")
		rep.Files = append(rep.Files, fileInfo{
			Path:    rel,
			Package: dir,
			Test:    test,
			LOC:     loc,
		})
	}

	dirs := keys(pkgFiles)
	sort.Strings(dirs)
	for _, dir := range dirs {
		pi := collectPackage(root, dir, pkgFiles[dir], files, paths, fset)
		rep.Packages = append(rep.Packages, pi)
	}

	var allSyms []symbol
	for i, f := range files {
		rel, _ := filepath.Rel(root, paths[i])
		rel = filepath.ToSlash(rel)
		dir := filepath.ToSlash(filepath.Dir(rel))
		if dir == "." {
			dir = "(root)"
		}
		src := string(mustRead(paths[i]))
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			sym := analyseFunc(fset, f, fn, dir, rel, src)
			allSyms = append(allSyms, sym)
			if sym.Test && (strings.HasPrefix(sym.Name, "Test") || strings.HasPrefix(sym.Name, "Fuzz")) {
				doc := ""
				if fn.Doc != nil {
					doc = strings.TrimSpace(fn.Doc.Text())
				}
				rep.Tests = append(rep.Tests, testFn{
					Name:    sym.Name,
					Package: dir,
					File:    rel,
					Line:    sym.Line,
					Doc:     doc,
				})
			}
			for _, c := range sym.Callees {
				rep.Calls = append(rep.Calls, callEdge{
					From: sym.ID,
					To:   c,
					File: rel,
					Line: sym.Line,
				})
			}
			collectErrors(fset, fn, rel, sym.ID, &rep.Errors)
			collectLogs(fset, fn, dir, rel, sym.ID, &rep.Logs)
			collectState(fset, fn, rel, sym.ID, &rep.StateWrites)
			collectLegacy(fset, fn, rel, sym.ID, &rep.Legacy)
		}
		collectTypeLegacy(fset, f, rel, &rep.Legacy)
		collectIfaces(fset, f, dir, rel, &rep.Interfaces)
	}

	called := map[string]int{}
	for _, e := range rep.Calls {
		called[bareName(e.To)]++
	}
	for i := range allSyms {
		s := &allSyms[i]
		s.Class = classify(*s, called)
		s.Review = reviewFlags(*s)
	}
	rep.Symbols = allSyms
	sort.Slice(rep.Tests, func(i, j int) bool {
		if rep.Tests[i].Package != rep.Tests[j].Package {
			return rep.Tests[i].Package < rep.Tests[j].Package
		}
		return rep.Tests[i].Name < rep.Tests[j].Name
	})
	return rep, nil
}

func collectPackage(root, dir string, idxs []int, files []*ast.File, paths []string, fset *token.FileSet) pkgInfo {
	pi := pkgInfo{Path: dir}
	impset := map[string]bool{}
	expset := map[string]bool{}
	for _, i := range idxs {
		f := files[i]
		rel, _ := filepath.Rel(root, paths[i])
		rel = filepath.ToSlash(rel)
		pi.Name = f.Name.Name
		pi.Files = append(pi.Files, rel)
		loc := countLOC(string(mustRead(paths[i])))
		if strings.HasSuffix(rel, "_test.go") {
			pi.TestLOC += loc
		} else {
			pi.ProdLOC += loc
		}
		if filepath.Base(rel) == "doc.go" && f.Doc != nil {
			pi.RoleComment = firstRole(f.Doc.Text())
		}
		if !strings.HasSuffix(rel, "_test.go") {
			for _, imp := range f.Imports {
				p, _ := strconv.Unquote(imp.Path.Value)
				impset[p] = true
			}
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Name.IsExported() && !strings.HasSuffix(rel, "_test.go") {
					id := funcID(dir, d)
					expset[id] = true
					if d.Recv != nil {
						pi.ExportMeths++
					} else {
						pi.ExportFuncs++
					}
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() && !strings.HasSuffix(rel, "_test.go") {
							expset[s.Name.Name] = true
							pi.ExportTypes++
							if st, ok := s.Type.(*ast.StructType); ok && st.Fields != nil {
								for _, f := range st.Fields.List {
									for _, n := range f.Names {
										if n.IsExported() {
											pi.ExportFields++
											expset[s.Name.Name+"."+n.Name] = true
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}
	pi.Imports = keys(impset)
	sort.Strings(pi.Imports)
	pi.Exports = keys(expset)
	sort.Strings(pi.Exports)
	sort.Strings(pi.Files)
	return pi
}

func analyseFunc(fset *token.FileSet, file *ast.File, fn *ast.FuncDecl, pkg, rel, src string) symbol {
	start := fset.Position(fn.Pos())
	end := fset.Position(fn.End())
	callees := unique(callNames(fn))
	writes := unique(stateWritesIn(fn))
	s := symbol{
		ID:          funcID(pkg, fn),
		Name:        fn.Name.Name,
		Package:     pkg,
		File:        rel,
		Line:        start.Line,
		EndLine:     end.Line,
		LOC:         locSpan(src, start.Line, end.Line),
		Nesting:     nesting(fn),
		Branches:    branches(fn),
		Params:      paramCount(fn),
		CalleeCount: len(callees),
		Callees:     callees,
		Exported:    fn.Name.IsExported(),
		Test:        strings.HasSuffix(rel, "_test.go") || isTestName(fn.Name.Name),
		Method:      fn.Recv != nil,
		Receiver:    recvName(fn),
		WritesState: writes,
		HasLog:      hasLog(fn),
		HasIO:       hasIO(fn),
	}
	return s
}

func funcID(pkg string, fn *ast.FuncDecl) string {
	if fn.Recv != nil && len(fn.Recv.List) > 0 {
		return pkg + "." + recvName(fn) + "." + fn.Name.Name
	}
	return pkg + "." + fn.Name.Name
}

func recvName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return ""
	}
	return exprString(fn.Recv.List[0].Type)
}

func paramCount(fn *ast.FuncDecl) int {
	if fn.Type.Params == nil {
		return 0
	}
	n := 0
	for _, f := range fn.Type.Params.List {
		if len(f.Names) == 0 {
			n++
			continue
		}
		n += len(f.Names)
	}
	return n
}

func nesting(fn *ast.FuncDecl) int {
	max := 0
	var walk func(ast.Node, int)
	walk = func(n ast.Node, depth int) {
		if n == nil {
			return
		}
		if depth > max {
			max = depth
		}
		switch x := n.(type) {
		case *ast.IfStmt:
			walk(x.Init, depth)
			walk(x.Cond, depth)
			walk(x.Body, depth+1)
			walk(x.Else, depth+1)
		case *ast.ForStmt:
			walk(x.Init, depth)
			walk(x.Cond, depth)
			walk(x.Post, depth)
			walk(x.Body, depth+1)
		case *ast.RangeStmt:
			walk(x.X, depth)
			walk(x.Body, depth+1)
		case *ast.SwitchStmt:
			walk(x.Init, depth)
			walk(x.Tag, depth)
			walk(x.Body, depth+1)
		case *ast.TypeSwitchStmt:
			walk(x.Init, depth)
			walk(x.Assign, depth)
			walk(x.Body, depth+1)
		case *ast.SelectStmt:
			walk(x.Body, depth+1)
		case *ast.FuncLit:
			walk(x.Body, depth+1)
		default:
			for _, c := range children(n) {
				walk(c, depth)
			}
		}
	}
	if fn.Body != nil {
		for _, st := range fn.Body.List {
			walk(st, 0)
		}
	}
	return max
}

func children(n ast.Node) []ast.Node {
	var out []ast.Node
	ast.Inspect(n, func(c ast.Node) bool {
		if c == nil || c == n {
			return true
		}
		out = append(out, c)
		return false
	})
	return out
}

func branches(fn *ast.FuncDecl) int {
	n := 0
	ast.Inspect(fn, func(node ast.Node) bool {
		switch x := node.(type) {
		case *ast.IfStmt:
			n++
		case *ast.CaseClause:
			n++
		case *ast.CommClause:
			n++
		case *ast.ForStmt, *ast.RangeStmt:
			n++
		case *ast.BinaryExpr:
			if x.Op == token.LAND || x.Op == token.LOR {
				n++
			}
		}
		return true
	})
	return n
}

func callNames(fn *ast.FuncDecl) []string {
	var out []string
	ast.Inspect(fn, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		out = append(out, exprString(c.Fun))
		return true
	})
	return out
}

func stateWritesIn(fn *ast.FuncDecl) []string {
	var out []string
	ast.Inspect(fn, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CallExpr:
			name := lastIdent(x.Fun)
			if stateWriteNames[name] {
				out = append(out, name)
			}
		case *ast.AssignStmt:
			for _, lhs := range x.Lhs {
				name := lastIdent(lhs)
				if name == "Active" || name == "active" || name == "V_active" {
					out = append(out, name)
				}
			}
		}
		return true
	})
	return out
}

func hasLog(fn *ast.FuncDecl) bool {
	found := false
	ast.Inspect(fn, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if logLevel(c) != "" {
			found = true
			return false
		}
		return true
	})
	return found
}

func hasIO(fn *ast.FuncDecl) bool {
	found := false
	ast.Inspect(fn, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		s := exprString(c.Fun)
		if strings.Contains(s, "http.") || strings.Contains(s, "os.") ||
			strings.Contains(s, "io.") || strings.Contains(s, "net.") ||
			strings.HasSuffix(s, ".Write") || strings.HasSuffix(s, ".Read") ||
			strings.HasSuffix(s, ".Dial") {
			found = true
			return false
		}
		return true
	})
	return found
}

func classify(s symbol, called map[string]int) string {
	if s.Test {
		return "TEST"
	}
	pkg := s.Package
	if strings.HasPrefix(pkg, "internal/adapter") || strings.HasPrefix(pkg, "cmd/") || strings.HasPrefix(pkg, "tools/") {
		return "ADAPTER"
	}
	name := s.Name
	if strings.Contains(strings.ToLower(name), "legacy") ||
		strings.Contains(strings.ToLower(name), "compat") ||
		name == "preferNearsForLoadSplit" {
		return "COMPATIBILITY"
	}
	if !s.Exported && !s.Test && called[s.Name] == 0 && !strings.HasPrefix(pkg, "internal/modelcheck") {
		return "DEAD"
	}
	if len(s.WritesState) > 0 {
		return "STATE_TRANSITION"
	}
	if pkg == "internal/protocol" && !s.HasLog && !s.HasIO {
		return "PURE"
	}
	if pkg == "internal/storage" {
		if s.Receiver == "*Coordinator" || s.Receiver == "*DataService" || s.Receiver == "*Authority" {
			return "ORCHESTRATION"
		}
		if s.Receiver == "*Store" || s.Receiver == "*State" || s.Receiver == "*metadataFSM" {
			return "STATE_TRANSITION"
		}
		for _, call := range s.Callees {
			if strings.Contains(call, "tx.Bucket") || strings.HasSuffix(call, ".Put") || strings.HasSuffix(call, ".Update") || strings.HasSuffix(call, ".Open") {
				return "STATE_TRANSITION"
			}
		}
	}
	if pkg == "indexus" {
		return "ORCHESTRATION"
	}
	if pkg == "internal/protocol" {
		return "STATE_TRANSITION"
	}
	return "PURE"
}

func reviewFlags(s symbol) []string {
	if s.Test {
		return nil
	}
	var flags []string
	if s.LOC > 40 {
		flags = append(flags, "loc>40")
	}
	if s.Nesting > 3 {
		flags = append(flags, "nesting>3")
	}
	if s.Params > 5 {
		flags = append(flags, "params>5")
	}
	if s.Branches > 8 {
		flags = append(flags, "branches>8")
	}
	if s.CalleeCount > 8 {
		flags = append(flags, "callees>8")
	}
	return flags
}

func collectErrors(fset *token.FileSet, fn *ast.FuncDecl, rel, sym string, er *errorReport) {
	ast.Inspect(fn, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CallExpr:
			name := exprString(x.Fun)
			pos := fset.Position(x.Pos())
			h := hit{File: rel, Line: pos.Line, Symbol: sym, Snippet: name}
			switch {
			case name == "errors.New" || name == "fmt.Errorf":
				h.Kind = name
				er.Defined = append(er.Defined, h)
			case name == "errors.Is" || name == "errors.As":
				h.Kind = name
				er.IsAs = append(er.IsAs, h)
			case name == "panic":
				h.Kind = "panic"
				er.Panics = append(er.Panics, h)
			case name == "strings.Contains" && callOnErrError(x):
				h.Kind = "strings.Contains(err.Error())"
				er.TextMatch = append(er.TextMatch, h)
			}
		case *ast.AssignStmt:
			if ignoresError(x) {
				pos := fset.Position(x.Pos())
				er.Ignored = append(er.Ignored, hit{
					Kind:    "ignored",
					File:    rel,
					Line:    pos.Line,
					Symbol:  sym,
					Snippet: exprString(x.Rhs[0]),
				})
			}
		}
		return true
	})
}

func callOnErrError(c *ast.CallExpr) bool {
	for _, a := range c.Args {
		call, ok := a.(*ast.CallExpr)
		if !ok {
			continue
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if ok && sel.Sel.Name == "Error" {
			return true
		}
	}
	return false
}

func ignoresError(a *ast.AssignStmt) bool {
	for _, lhs := range a.Lhs {
		id, ok := lhs.(*ast.Ident)
		if ok && id.Name == "_" {
			return true
		}
	}
	return false
}

func collectLogs(fset *token.FileSet, fn *ast.FuncDecl, pkg, rel, sym string, out *[]logHit) {
	ast.Inspect(fn, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		level := logLevel(c)
		if level == "" {
			return true
		}
		pos := fset.Position(c.Pos())
		*out = append(*out, logHit{
			Level:   level,
			Package: pkg,
			File:    rel,
			Line:    pos.Line,
			Symbol:  sym,
			Message: firstStringArg(c),
		})
		return true
	})
}

func logLevel(c *ast.CallExpr) string {
	name := lastIdent(c.Fun)
	recv := exprString(c.Fun)
	isLog := strings.HasPrefix(recv, "log.") || strings.HasPrefix(recv, "slog.") ||
		strings.Contains(recv, "Logger") || strings.Contains(recv, "logger")
	if !isLog {
		return ""
	}
	switch name {
	case "Debug", "DebugContext":
		return "DEBUG"
	case "Info", "InfoContext":
		return "INFO"
	case "Warn", "WarnContext", "Warning":
		return "WARN"
	case "Error", "ErrorContext":
		return "ERROR"
	case "Print", "Printf", "Println":
		return "INFO"
	case "Fatal", "Fatalf", "Fatalln":
		return "ERROR"
	}
	return ""
}

func firstStringArg(c *ast.CallExpr) string {
	for _, a := range c.Args {
		if lit, ok := a.(*ast.BasicLit); ok && lit.Kind == token.STRING {
			s, _ := strconv.Unquote(lit.Value)
			return s
		}
	}
	return ""
}

func collectState(fset *token.FileSet, fn *ast.FuncDecl, rel, sym string, out *[]hit) {
	ast.Inspect(fn, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CallExpr:
			name := lastIdent(x.Fun)
			if stateWriteNames[name] {
				pos := fset.Position(x.Pos())
				*out = append(*out, hit{
					Kind:    name,
					File:    rel,
					Line:    pos.Line,
					Symbol:  sym,
					Snippet: exprString(x.Fun),
				})
			}
		case *ast.AssignStmt:
			for _, lhs := range x.Lhs {
				name := lastIdent(lhs)
				if name == "Active" || name == "active" || name == "V_active" {
					pos := fset.Position(x.Pos())
					*out = append(*out, hit{
						Kind:    "assign." + name,
						File:    rel,
						Line:    pos.Line,
						Symbol:  sym,
						Snippet: exprString(lhs),
					})
				}
			}
		}
		return true
	})
}

func collectLegacy(fset *token.FileSet, fn *ast.FuncDecl, rel, sym string, out *[]hit) {
	ast.Inspect(fn, func(n ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok {
			return true
		}
		class, hitName := legacyIdents[id.Name]
		if !hitName {
			return true
		}
		pos := fset.Position(id.Pos())
		*out = append(*out, hit{
			Kind:    id.Name,
			File:    rel,
			Line:    pos.Line,
			Symbol:  sym,
			Snippet: id.Name,
			Class:   class,
		})
		return true
	})
	if fn.Name != nil && fn.Name.Name == "Ready" {
		pos := fset.Position(fn.Pos())
		*out = append(*out, hit{
			Kind:    "Ready()",
			File:    rel,
			Line:    pos.Line,
			Symbol:  sym,
			Snippet: "func Ready",
			Class:   "R1",
		})
	}
}

func collectTypeLegacy(fset *token.FileSet, f *ast.File, rel string, out *[]hit) {
	ast.Inspect(f, func(n ast.Node) bool {
		ts, ok := n.(*ast.TypeSpec)
		if !ok {
			return true
		}
		if class, ok := legacyIdents[ts.Name.Name]; ok {
			pos := fset.Position(ts.Pos())
			*out = append(*out, hit{
				Kind:    ts.Name.Name,
				File:    rel,
				Line:    pos.Line,
				Symbol:  ts.Name.Name,
				Snippet: "type " + ts.Name.Name,
				Class:   class,
			})
		}
		return true
	})
}

func collectIfaces(fset *token.FileSet, f *ast.File, pkg, rel string, out *[]ifaceInfo) {
	ast.Inspect(f, func(n ast.Node) bool {
		ts, ok := n.(*ast.TypeSpec)
		if !ok {
			return true
		}
		it, ok := ts.Type.(*ast.InterfaceType)
		if !ok || it.Methods == nil {
			return true
		}
		if strings.HasSuffix(rel, "_test.go") {
			return true
		}
		var methods []string
		for _, m := range it.Methods.List {
			for _, name := range m.Names {
				methods = append(methods, name.Name)
			}
		}
		pos := fset.Position(ts.Pos())
		*out = append(*out, ifaceInfo{
			Name:    ts.Name.Name,
			Package: pkg,
			File:    rel,
			Line:    pos.Line,
			Methods: len(methods),
			List:    methods,
		})
		return true
	})
}

func exprString(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return exprString(x.X) + "." + x.Sel.Name
	case *ast.StarExpr:
		return "*" + exprString(x.X)
	case *ast.IndexExpr:
		return exprString(x.X)
	case *ast.IndexListExpr:
		return exprString(x.X)
	case *ast.ParenExpr:
		return exprString(x.X)
	case *ast.CallExpr:
		return exprString(x.Fun) + "()"
	default:
		return fmt.Sprintf("%T", e)
	}
}

func lastIdent(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return x.Sel.Name
	case *ast.StarExpr:
		return lastIdent(x.X)
	case *ast.ParenExpr:
		return lastIdent(x.X)
	case *ast.IndexExpr:
		return lastIdent(x.X)
	default:
		return ""
	}
}

func firstRole(doc string) string {
	lines := strings.Split(doc, "\n")
	inRole := false
	var buf []string
	for _, line := range lines {
		trim := strings.TrimSpace(line)
		if strings.EqualFold(trim, "ROLE") {
			inRole = true
			continue
		}
		if inRole {
			if trim == "" {
				if len(buf) > 0 {
					break
				}
				continue
			}
			if allUpper(trim) && len(trim) < 24 {
				break
			}
			buf = append(buf, trim)
		}
	}
	if len(buf) > 0 {
		return strings.Join(buf, " ")
	}
	for _, line := range lines {
		if t := strings.TrimSpace(line); t != "" {
			return t
		}
	}
	return ""
}

func allUpper(s string) bool {
	has := false
	for _, r := range s {
		if unicode.IsLetter(r) {
			has = true
			if !unicode.IsUpper(r) {
				return false
			}
		}
	}
	return has
}

func isTestName(name string) bool {
	return strings.HasPrefix(name, "Test") || strings.HasPrefix(name, "Fuzz") || strings.HasPrefix(name, "Benchmark")
}

func locSpan(src string, start, end int) int {
	lines := strings.Split(src, "\n")
	if start < 1 {
		start = 1
	}
	if end > len(lines) {
		end = len(lines)
	}
	n := 0
	for i := start - 1; i < end && i < len(lines); i++ {
		t := strings.TrimSpace(lines[i])
		if t == "" || strings.HasPrefix(t, "//") {
			continue
		}
		n++
	}
	return n
}

func countLOC(src string) int {
	n := 0
	for _, line := range strings.Split(src, "\n") {
		t := strings.TrimSpace(line)
		if t == "" || strings.HasPrefix(t, "//") {
			continue
		}
		n++
	}
	return n
}

func mustRead(path string) []byte {
	b, err := os.ReadFile(path)
	if err != nil {
		fail(err)
	}
	return b
}

func unique(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func keys[T any](m map[string]T) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func bareName(s string) string {
	if i := strings.LastIndex(s, "."); i >= 0 {
		return s[i+1:]
	}
	return s
}
