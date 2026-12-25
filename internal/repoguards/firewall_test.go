package repoguards_test

import (
	"bufio"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

var forbiddenModulePatterns = []string{
	"hashicorp/",
	"github.com/hashicorp/",
	"github.com/tree-db/raft",
	"go.etcd.io/bbolt",
	"github.com/boltdb/",
	"github.com/lni/dragonboat",
	"github.com/armon/go-metrics",
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate go.mod above %q", wd)
		}
		dir = parent
	}
}

func matchesForbiddenModule(path string) (string, bool) {
	lower := strings.ToLower(strings.TrimSpace(path))
	for _, pat := range forbiddenModulePatterns {
		if strings.HasPrefix(lower, pat) || strings.Contains(lower, "/"+pat) {
			return pat, true
		}
	}
	return "", false
}

func TestGoModDependencyFirewall(t *testing.T) {
	root := repoRoot(t)
	goModPath := filepath.Join(root, "go.mod")

	f, err := os.Open(goModPath)
	if err != nil {
		t.Fatalf("open %s: %v", goModPath, err)
	}
	defer func() { _ = f.Close() }()

	inBlock := false
	lineNum := 0
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		lineNum++
		line := scanner.Text()
		if idx := strings.Index(line, "//"); idx >= 0 {
			line = line[:idx]
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "require (") || strings.HasPrefix(line, "replace (") {
			inBlock = true
			continue
		}
		if inBlock && line == ")" {
			inBlock = false
			continue
		}

		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}

		var candidates []string
		switch {
		case fields[0] == "require" && len(fields) >= 2:
			candidates = append(candidates, fields[1])
		case fields[0] == "replace":
			for _, tok := range fields[1:] {
				if tok == "=>" {
					continue
				}
				candidates = append(candidates, tok)
			}
		case inBlock:
			for _, tok := range fields {
				if tok == "=>" {
					continue
				}
				candidates = append(candidates, tok)
			}
		}

		for _, modPath := range candidates {
			if pat, bad := matchesForbiddenModule(modPath); bad {
				t.Errorf("go.mod:%d: forbidden dependency %q matches blocked pattern %q", lineNum, modPath, pat)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan go.mod: %v", err)
	}
}

func TestASTImportFirewall(t *testing.T) {
	root := repoRoot(t)
	fset := token.NewFileSet()

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}

		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)

		fileAST, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			t.Errorf("%s: parse imports: %v", relSlash, err)
			return nil
		}

		for _, imp := range fileAST.Imports {
			importPath, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Errorf("%s: unquote import %s: %v", relSlash, imp.Path.Value, err)
				continue
			}

			if importPath == "treedb.dev/internal" || strings.HasPrefix(importPath, "treedb.dev/internal/") {
				t.Errorf("%s: forbidden internal treedb import %q (must use public treedb.dev, treedb.dev/replication, treedb.dev/objstore, treedb.dev/collections, treedb.dev/engine/*, treedb.dev/sql, or treedb.dev/protocol/* seams)", relSlash, importPath)
			}
			if pat, bad := matchesForbiddenModule(importPath); bad {
				t.Errorf("%s: forbidden import %q matches blocked pattern %q", relSlash, importPath, pat)
			}
			if strings.HasPrefix(relSlash, "virtuallog/") && strings.HasPrefix(importPath, "go.etcd.io/raft") {
				t.Errorf("%s: virtuallog package must remain consensus-library-agnostic (found import %q)", relSlash, importPath)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk repo: %v", err)
	}
}
