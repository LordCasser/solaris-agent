package internal_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	modulePath     = "github.com/LordCasser/solaris-agent/go/v2"
	internalPrefix = modulePath + "/internal/"
)

type pkgSpec struct {
	layer   int
	subRank int
	group   string
}

var declaredInternalPackages = map[string]pkgSpec{
	// L0
	"internal/errors": {layer: 0, subRank: 0, group: "errors"},
	"internal/util":   {layer: 0, subRank: 1, group: "util"},

	// L1
	"internal/definitions": {layer: 1, subRank: 0, group: "definitions"},
	"internal/records":     {layer: 1, subRank: 1, group: "records"},

	// L2
	"internal/storage":        {layer: 2, subRank: 0, group: "storage"},
	"internal/llm/projection": {layer: 2, subRank: 0, group: "llm"},
	"internal/llm/wire":       {layer: 2, subRank: 1, group: "llm"},
	"internal/llm/chat":       {layer: 2, subRank: 2, group: "llm"},
	"internal/llm/responses":  {layer: 2, subRank: 2, group: "llm"},
	"internal/llm/anthropic":  {layer: 2, subRank: 2, group: "llm"},
	"internal/llm/estimate":   {layer: 2, subRank: 3, group: "llm"},
	"internal/llm":            {layer: 2, subRank: 4, group: "llm"},

	// L3
	"internal/surface": {layer: 3, subRank: 0, group: "surface"},

	// L4
	"internal/runtime/errorpolicy":   {layer: 4, subRank: 0, group: "runtime"},
	"internal/runtime/prompts":       {layer: 4, subRank: 0, group: "runtime"},
	"internal/runtime/scheduler":     {layer: 4, subRank: 0, group: "runtime"},
	"internal/runtime/taskboard":     {layer: 4, subRank: 0, group: "runtime"},
	"internal/runtime/tools":         {layer: 4, subRank: 0, group: "runtime"},
	"internal/runtime/host":          {layer: 4, subRank: 1, group: "runtime"},
	"internal/runtime/context":       {layer: 4, subRank: 2, group: "runtime"},
	"internal/runtime/interaction":   {layer: 4, subRank: 2, group: "runtime"},
	"internal/runtime/sideband":      {layer: 4, subRank: 3, group: "runtime"},
	"internal/runtime/collaboration": {layer: 4, subRank: 4, group: "runtime"},
	"internal/runtime/execution":     {layer: 4, subRank: 5, group: "runtime"},

	// L5
	"internal/observation": {layer: 5, subRank: 0, group: "l5"},
	"internal/session":     {layer: 5, subRank: 1, group: "l5"},
	"internal/server":      {layer: 5, subRank: 2, group: "l5"},
}

func resolveInternalSpec(relPkg string) (pkgSpec, bool) {
	if spec, ok := declaredInternalPackages[relPkg]; ok {
		return spec, true
	}
	return pkgSpec{}, false
}

func isForbiddenL1Import(imp string) bool {
	switch imp {
	case "os", "net", "net/http", "os/exec", "syscall", "golang.org/x/sys":
		return true
	}
	if strings.HasPrefix(imp, "net/http/") ||
		strings.HasPrefix(imp, "os/exec/") ||
		strings.HasPrefix(imp, "golang.org/x/sys/") {
		return true
	}
	return false
}

func checkEdge(srcRelPkg, imp string) string {
	// go/mcp and go/examples must NEVER import go/internal/...
	if srcRelPkg == "mcp" || strings.HasPrefix(srcRelPkg, "mcp/") ||
		srcRelPkg == "examples" || strings.HasPrefix(srcRelPkg, "examples/") {
		if imp == modulePath+"/internal" || strings.HasPrefix(imp, internalPrefix) {
			return "external subpackage " + srcRelPkg + " must not import internal package " + imp
		}
		return ""
	}

	// Root facade `package solarisagent` may import any internal package.
	if srcRelPkg == "." {
		return ""
	}

	if !strings.HasPrefix(srcRelPkg, "internal/") {
		return ""
	}

	srcSpec, ok := resolveInternalSpec(srcRelPkg)
	if !ok {
		return "undeclared internal package " + srcRelPkg + " (register in 6-layer DAG table)"
	}

	// L0 errors is strictly stdlib-only.
	if srcRelPkg == "internal/errors" {
		if strings.Contains(imp, ".") {
			return "L0 internal/errors must be stdlib-only, found import " + imp
		}
	}

	// L1 strictly forbids OS/net/http/exec/syscall/x/sys I/O imports.
	if srcSpec.layer == 1 && isForbiddenL1Import(imp) {
		return "L1 package " + srcRelPkg + " forbids I/O import " + imp
	}

	// Only check intra-module internal dependencies below.
	if imp == modulePath {
		return srcRelPkg + " must not import root facade " + modulePath
	}
	if !strings.HasPrefix(imp, internalPrefix) {
		return ""
	}

	dstRelPkg := strings.TrimPrefix(imp, modulePath+"/")
	dstSpec, ok := resolveInternalSpec(dstRelPkg)
	if !ok {
		return srcRelPkg + " imports undeclared internal package " + dstRelPkg
	}

	// No upward dependencies.
	if dstSpec.layer > srcSpec.layer {
		return "upward import forbidden: " + srcRelPkg + " (L" + strconv.Itoa(srcSpec.layer) + ") -> " + dstRelPkg + " (L" + strconv.Itoa(dstSpec.layer) + ")"
	}

	// L3 internal/surface must NEVER import internal/storage or internal/llm.
	if srcSpec.layer == 3 && dstSpec.layer == 2 {
		return "L3 " + srcRelPkg + " forbids L2 import " + dstRelPkg
	}

	// Same-layer strict DAG rules.
	if dstSpec.layer == srcSpec.layer {
		if srcRelPkg == dstRelPkg {
			return ""
		}
		switch srcSpec.layer {
		case 0:
			// L0: util -> errors only.
			if dstSpec.subRank >= srcSpec.subRank {
				return "invalid intra-L0 import: " + srcRelPkg + " -> " + dstRelPkg
			}
		case 1:
			// L1: records -> definitions only.
			if dstSpec.subRank >= srcSpec.subRank {
				return "invalid intra-L1 import: " + srcRelPkg + " -> " + dstRelPkg
			}
		case 2:
			// L2: storage and llm are isolated siblings; llm obeys strict rank order.
			if srcSpec.group != dstSpec.group {
				return "invalid cross-sibling L2 import: " + srcRelPkg + " -> " + dstRelPkg
			}
			if dstSpec.subRank >= srcSpec.subRank {
				return "invalid intra-L2 llm import: " + srcRelPkg + " -> " + dstRelPkg
			}
		case 3:
			return "invalid intra-L3 import: " + srcRelPkg + " -> " + dstRelPkg
		case 4:
			// L4: prompts/scheduler/taskboard/tools -> host -> context/interaction -> sideband -> collaboration -> execution.
			if dstSpec.subRank >= srcSpec.subRank {
				return "invalid intra-L4 import: " + srcRelPkg + " -> " + dstRelPkg
			}
		case 5:
			// L5: server -> session -> observation.
			if dstSpec.subRank >= srcSpec.subRank {
				return "invalid intra-L5 import: " + srcRelPkg + " -> " + dstRelPkg
			}
		}
	}

	return ""
}

func TestSixLayerInternalDAG(t *testing.T) {
	// dag_test.go sits in go/internal/, so module root is parent directory `..`.
	goRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve go module root: %v", err)
	}

	fset := token.NewFileSet()
	graph := make(map[string][]string)

	err = filepath.WalkDir(goRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "vendor" || name == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}

		relDir, err := filepath.Rel(goRoot, filepath.Dir(path))
		if err != nil {
			return err
		}
		relPkg := filepath.ToSlash(relDir)
		isTestFile := strings.HasSuffix(d.Name(), "_test.go")

		fileAST, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			t.Errorf("parse %s: %v", path, err)
			return nil
		}

		// Skip cross-layer checks ONLY for external `package *_test` tests and module-root tests.
		isExternalTest := isTestFile && strings.HasSuffix(fileAST.Name.Name, "_test")
		isRootTest := isTestFile && relPkg == "."
		isMCP := relPkg == "mcp" || strings.HasPrefix(relPkg, "mcp/")

		if !isMCP && (isExternalTest || isRootTest) {
			return nil
		}
		// Skip internal directory itself if only internal_test resides there.
		if relPkg == "internal" && isTestFile {
			return nil
		}

		if !isTestFile && strings.HasPrefix(relPkg, "internal/") {
			if _, ok := resolveInternalSpec(relPkg); !ok {
				t.Errorf("%s: undeclared internal package %q", path, relPkg)
				return nil
			}
		}

		for _, impSpec := range fileAST.Imports {
			impPath, err := strconv.Unquote(impSpec.Path.Value)
			if err != nil {
				t.Errorf("%s: invalid import literal %s: %v", path, impSpec.Path.Value, err)
				continue
			}
			if msg := checkEdge(relPkg, impPath); msg != "" {
				t.Errorf("%s: %s", path, msg)
			}
			if !isTestFile && strings.HasPrefix(relPkg, "internal/") && strings.HasPrefix(impPath, internalPrefix) {
				dstRel := strings.TrimPrefix(impPath, modulePath+"/")
				if !slices.Contains(graph[relPkg], dstRel) {
					graph[relPkg] = append(graph[relPkg], dstRel)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk go module: %v", err)
	}

	// Verify 0 cycles across the internal package graph via 3-color DFS.
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	color := make(map[string]int, len(graph))
	var dfs func(node string, stack []string)
	dfs = func(node string, stack []string) {
		color[node] = visiting
		for _, next := range graph[node] {
			switch color[next] {
			case visiting:
				t.Errorf("dependency cycle detected: %s -> %s", strings.Join(append(stack, node), " -> "), next)
			case unvisited:
				dfs(next, append(stack, node))
			}
		}
		color[node] = visited
	}
	for pkg := range graph {
		if color[pkg] == unvisited {
			dfs(pkg, nil)
		}
	}
}

func TestDAGGuardRejectsViolations(t *testing.T) {
	forbidden := [][2]string{
		{"internal/errors", "github.com/google/uuid"},
		{"internal/errors", modulePath + "/internal/util"},
		{"internal/util", modulePath + "/internal/definitions"},
		{"internal/definitions", "os"},
		{"internal/definitions", "net"},
		{"internal/definitions", "net/http"},
		{"internal/definitions", "os/exec"},
		{"internal/definitions", "syscall"},
		{"internal/definitions", "golang.org/x/sys/unix"},
		{"internal/definitions", modulePath + "/internal/records"},
		{"internal/records", "net/http"},
		{"internal/records", modulePath + "/internal/storage"},
		{"internal/storage", modulePath + "/internal/llm"},
		{"internal/llm/wire", modulePath + "/internal/llm/chat"},
		{"internal/llm/chat", modulePath + "/internal/llm/responses"},
		{"internal/llm/anthropic", modulePath + "/internal/llm/estimate"},
		{"internal/llm", modulePath + "/internal/runtime/execution"},
		{"internal/surface", modulePath + "/internal/storage"},
		{"internal/surface", modulePath + "/internal/llm"},
		{"internal/surface", modulePath + "/internal/llm/projection"},
		{"internal/runtime/prompts", modulePath + "/internal/runtime/host"},
		{"internal/runtime/tools", modulePath + "/internal/runtime/scheduler"},
		{"internal/runtime/context", modulePath + "/internal/runtime/interaction"},
		{"internal/runtime/sideband", modulePath + "/internal/runtime/collaboration"},
		{"internal/runtime/collaboration", modulePath + "/internal/runtime/execution"},
		{"internal/observation", modulePath + "/internal/session"},
		{"internal/session", modulePath + "/internal/server"},
		{"mcp", modulePath + "/internal/errors"},
		{"mcp", modulePath + "/internal/definitions"},
	}
	for _, pair := range forbidden {
		if msg := checkEdge(pair[0], pair[1]); msg == "" {
			t.Errorf("expected DAG violation for %s -> %s, got none", pair[0], pair[1])
		}
	}

	allowed := [][2]string{
		{"internal/util", modulePath + "/internal/errors"},
		{"internal/definitions", "net/url"},
		{"internal/definitions", "net/netip"},
		{"internal/records", modulePath + "/internal/definitions"},
		{"internal/llm/wire", modulePath + "/internal/llm/projection"},
		{"internal/llm/estimate", modulePath + "/internal/llm/anthropic"},
		{"internal/llm", modulePath + "/internal/llm/estimate"},
		{"internal/surface", modulePath + "/internal/records"},
		{"internal/runtime/host", modulePath + "/internal/runtime/tools"},
		{"internal/runtime/context", modulePath + "/internal/runtime/host"},
		{"internal/runtime/execution", modulePath + "/internal/runtime/collaboration"},
		{"internal/session", modulePath + "/internal/observation"},
		{"internal/server", modulePath + "/internal/session"},
		{"mcp", modulePath},
	}
	for _, pair := range allowed {
		if msg := checkEdge(pair[0], pair[1]); msg != "" {
			t.Errorf("unexpected DAG rejection for valid edge %s -> %s: %s", pair[0], pair[1], msg)
		}
	}
}
