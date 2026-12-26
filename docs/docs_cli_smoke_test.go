package docs_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/dr"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/txn"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

var requiredDocFiles = []string{
	"../README.md",
	"architecture.md",
	"multi-protocol-ha-mtls.md",
	"sharding-and-autobalancing.md",
	"s3-r2-cold-tiering.md",
	"distributed-transactions-ssi-si.md",
	"s3-r2-branching-and-query-workers.md",
	"multi-region-topologies-and-dr.md",
	"async-active-active-crdts.md",
}

var m4m6DocFiles = []string{
	"distributed-transactions-ssi-si.md",
	"s3-r2-branching-and-query-workers.md",
	"multi-region-topologies-and-dr.md",
	"async-active-active-crdts.md",
}

var cliBinaries = []string{
	"treedb-node",
	"treedb-safekeeper",
	"treedb-controlplane",
}

func TestDocs_CLIFlagsAndConfigSnippetsParseCleanly(t *testing.T) {
	docsDir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	repoRoot := filepath.Dir(docsDir)

	// 1. Verify all 9 required Markdown documents exist and are non-empty.
	docContents := make(map[string]string, len(requiredDocFiles))
	for _, rel := range requiredDocFiles {
		fullPath := filepath.Join(docsDir, rel)
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			t.Fatalf("required doc %q missing or unreadable: %v", rel, err)
		}
		text := strings.TrimSpace(string(raw))
		if text == "" {
			t.Fatalf("required doc %q is empty", rel)
		}
		docContents[rel] = string(raw)
	}

	// 2. Build the real CLI binaries and extract their exact -h flag sets.
	validFlags := buildAndInspectCLIFlags(t, repoRoot)

	// 3. Extract all registered HTTP routes from node/, controlplane/, cmd/treedb-controlplane/.
	registeredRoutes := extractRegisteredHTTPRoutes(t, repoRoot)
	if len(registeredRoutes) == 0 {
		t.Fatalf("failed to extract any registered HTTP routes from codebase")
	}

	// 4. Audit every Markdown document for headings, local links, CLI flags,
	//    documented HTTP routes, and strict JSON config/request snippets.
	binaryCounts := make(map[string]int, len(cliBinaries))
	schemaCounts := make(map[string]int)
	verifiedFlagsTotal := 0
	verifiedRoutesTotal := 0
	verifiedCurlJSONTotal := 0

	for _, rel := range requiredDocFiles {
		content := docContents[rel]
		baseDir := filepath.Dir(filepath.Join(docsDir, rel))

		blocks, stripped := parseMarkdownFences(t, rel, content)
		checkMarkdownHeadingsAndLinks(t, rel, baseDir, stripped)

		for _, blk := range blocks {
			switch blk.lang {
			case "sh", "bash", "shell":
				verifiedFlagsTotal += verifyShellBlock(t, rel, blk, validFlags, binaryCounts)
				routes, curlJSON := verifyRoutesInText(t, rel, blk.startLine+1, blk.body, registeredRoutes, true)
				verifiedRoutesTotal += routes
				verifiedCurlJSONTotal += curlJSON
			case "json":
				if blk.schema == "" {
					t.Errorf("%s:%d: fenced json block is missing a preceding <!-- schema: <pkg.Type> --> annotation", rel, blk.startLine)
					continue
				}
				verifyJSONSnippet(t, rel, blk)
				schemaCounts[blk.schema]++
			}
		}

		// Also verify explicit HTTP method + path references in prose/tables.
		routes, _ := verifyRoutesInText(t, rel, 1, stripped, registeredRoutes, false)
		verifiedRoutesTotal += routes
	}

	for _, bin := range cliBinaries {
		if binaryCounts[bin] == 0 {
			t.Errorf("expected at least one documented CLI command invoking %q across the %d docs", bin, len(requiredDocFiles))
		}
	}
	if verifiedFlagsTotal == 0 {
		t.Errorf("expected documented CLI flags to be verified across docs, got 0")
	}
	if verifiedRoutesTotal == 0 {
		t.Errorf("expected documented HTTP routes to be verified across docs, got 0")
	}
	if verifiedCurlJSONTotal == 0 {
		t.Errorf("expected documented inline curl JSON payloads to be verified across docs, got 0")
	}
	if len(schemaCounts) < 3 {
		t.Errorf("expected at least 3 distinct strict JSON config/request schemas verified across docs, got %d (%v)", len(schemaCounts), schemaCounts)
	}

	t.Logf("verified docs: files=%d cli_invocations=%v flags=%d http_routes=%d curl_json=%d json_schemas=%v",
		len(requiredDocFiles), binaryCounts, verifiedFlagsTotal, verifiedRoutesTotal, verifiedCurlJSONTotal, schemaCounts)
}

func buildAndInspectCLIFlags(t *testing.T, repoRoot string) map[string]map[string]bool {
	t.Helper()
	binDir := t.TempDir()
	flagLineRe := regexp.MustCompile(`(?m)^\s*-([a-zA-Z0-9][a-zA-Z0-9_-]*)\b`)

	out := make(map[string]map[string]bool, len(cliBinaries))
	for _, bin := range cliBinaries {
		binPath := filepath.Join(binDir, bin)
		buildCmd := exec.Command("go", "build", "-trimpath", "-o", binPath, "./cmd/"+bin)
		buildCmd.Dir = repoRoot
		if raw, err := buildCmd.CombinedOutput(); err != nil {
			t.Fatalf("go build ./cmd/%s failed: %v\n%s", bin, err, string(raw))
		}

		helpCmd := exec.Command(binPath, "-h")
		helpOut, _ := helpCmd.CombinedOutput()
		matches := flagLineRe.FindAllStringSubmatch(string(helpOut), -1)
		flags := make(map[string]bool, len(matches))
		for _, m := range matches {
			flags[m[1]] = true
		}
		if len(flags) == 0 {
			t.Fatalf("extracted 0 flags from %s -h output:\n%s", bin, string(helpOut))
		}
		out[bin] = flags
	}
	out["treedb-controlplane dr-recover"] = extractDRRecoverFlags(t, repoRoot)
	return out
}

func extractDRRecoverFlags(t *testing.T, repoRoot string) map[string]bool {
	t.Helper()
	drCmdPath := filepath.Join(repoRoot, "cmd", "treedb-controlplane", "dr_cmd.go")
	fset := token.NewFileSet()
	fileAST, err := parser.ParseFile(fset, drCmdPath, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", drCmdPath, err)
	}
	flags := make(map[string]bool)
	ast.Inspect(fileAST, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) < 1 {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		ident, ok := sel.X.(*ast.Ident)
		if !ok || ident.Name != "fs" {
			return true
		}
		switch sel.Sel.Name {
		case "String", "Bool", "Duration", "Int", "Int64", "Uint", "Uint64", "Float64":
			if lit, ok := call.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if name, err := strconv.Unquote(lit.Value); err == nil && name != "" {
					flags[name] = true
				}
			}
		}
		return true
	})
	if len(flags) == 0 {
		t.Fatalf("extracted 0 flags from %s", drCmdPath)
	}
	return flags
}

type fencedBlock struct {
	lang      string
	schema    string
	startLine int
	body      string
}

var schemaHintRe = regexp.MustCompile(`^<!--\s*schema:\s*([a-zA-Z0-9_.-]+)\s*-->$`)

// parseCommonMarkFenceOpen parses a CommonMark opening code fence:
// up to 3 leading spaces, >=3 backticks or tildes, optional info string
// (backtick info strings may not contain backticks).
func parseCommonMarkFenceOpen(line string) (char byte, count int, lang string, ok bool) {
	line = strings.TrimSuffix(line, "\r")
	i := 0
	for i < len(line) && i < 3 && line[i] == ' ' {
		i++
	}
	if i >= len(line) || (line[i] != '`' && line[i] != '~') {
		return 0, 0, "", false
	}
	ch := line[i]
	j := i
	for j < len(line) && line[j] == ch {
		j++
	}
	n := j - i
	if n < 3 {
		return 0, 0, "", false
	}
	info := strings.TrimSpace(line[j:])
	if ch == '`' && strings.ContainsRune(info, '`') {
		return 0, 0, "", false
	}
	if fields := strings.Fields(info); len(fields) > 0 {
		lang = strings.ToLower(fields[0])
	}
	return ch, n, lang, true
}

// isCommonMarkFenceClose checks a CommonMark closing code fence:
// up to 3 leading spaces, >= openCount of openChar, followed only by spaces/tabs.
func isCommonMarkFenceClose(line string, openChar byte, openCount int) bool {
	line = strings.TrimSuffix(line, "\r")
	i := 0
	for i < len(line) && i < 3 && line[i] == ' ' {
		i++
	}
	j := i
	for j < len(line) && line[j] == openChar {
		j++
	}
	if j-i < openCount {
		return false
	}
	return strings.Trim(line[j:], " \t") == ""
}

// parseMarkdownFences extracts CommonMark fenced code blocks and produces a
// line-preserving stripped copy of content using the exact same fence parser.
func parseMarkdownFences(t *testing.T, docRel, content string) ([]fencedBlock, string) {
	t.Helper()
	lines := strings.Split(content, "\n")
	var (
		blocks        []fencedBlock
		stripped      = make([]string, len(lines))
		inBlock       bool
		openChar      byte
		openCount     int
		cur           fencedBlock
		bodyLines     []string
		pendingSchema string
	)
	for i, rawLine := range lines {
		lineNum := i + 1
		trimmed := strings.TrimSpace(rawLine)
		if !inBlock {
			if m := schemaHintRe.FindStringSubmatch(trimmed); m != nil {
				pendingSchema = m[1]
				stripped[i] = rawLine
				continue
			}
			if ch, cnt, lang, ok := parseCommonMarkFenceOpen(rawLine); ok {
				inBlock = true
				openChar = ch
				openCount = cnt
				cur = fencedBlock{
					lang:      lang,
					schema:    pendingSchema,
					startLine: lineNum,
				}
				bodyLines = nil
				pendingSchema = ""
				stripped[i] = ""
				continue
			}
			if trimmed != "" {
				pendingSchema = ""
			}
			stripped[i] = rawLine
			continue
		}
		stripped[i] = ""
		if isCommonMarkFenceClose(rawLine, openChar, openCount) {
			cur.body = strings.Join(bodyLines, "\n")
			blocks = append(blocks, cur)
			inBlock = false
			continue
		}
		bodyLines = append(bodyLines, rawLine)
	}
	if inBlock {
		t.Errorf("%s:%d: unterminated fenced code block", docRel, cur.startLine)
	}
	return blocks, strings.Join(stripped, "\n")
}

func verifyShellBlock(
	t *testing.T,
	docRel string,
	blk fencedBlock,
	validFlags map[string]map[string]bool,
	binaryCounts map[string]int,
) int {
	t.Helper()
	// Join backslash-continued lines while preserving command start lines.
	type joinedCmd struct {
		lineNum int
		text    string
	}
	rawLines := strings.Split(blk.body, "\n")
	var cmds []joinedCmd
	var buf strings.Builder
	cmdStart := 0
	for i, raw := range rawLines {
		lineNum := blk.startLine + 1 + i
		trimmed := strings.TrimSpace(raw)
		if buf.Len() == 0 {
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			cmdStart = lineNum
		}
		if strings.HasSuffix(trimmed, `\`) {
			buf.WriteString(strings.TrimSuffix(trimmed, `\`))
			buf.WriteByte(' ')
			continue
		}
		buf.WriteString(trimmed)
		cmds = append(cmds, joinedCmd{lineNum: cmdStart, text: buf.String()})
		buf.Reset()
	}
	if buf.Len() > 0 {
		cmds = append(cmds, joinedCmd{lineNum: cmdStart, text: buf.String()})
	}

	verifiedFlags := 0
	for _, cmd := range cmds {
		// Split chained commands on &&, ||, ;, or | outside quotes.
		segments := splitShellSegments(cmd.text)
		for _, seg := range segments {
			tokens := tokenizeShell(seg)
			if len(tokens) == 0 {
				continue
			}
			// Skip leading env assignments (KEY=VAL).
			idx := 0
			for idx < len(tokens) && strings.Contains(tokens[idx], "=") && !strings.HasPrefix(tokens[idx], "-") {
				idx++
			}
			if idx >= len(tokens) {
				continue
			}
			exe := filepath.Base(tokens[idx])
			flagsMap, ok := validFlags[exe]
			if !ok {
				continue
			}
			binaryCounts[exe]++
			flagStart := idx + 1
			if exe == "treedb-controlplane" && flagStart < len(tokens) && tokens[flagStart] == "dr-recover" {
				if subFlags, hasSub := validFlags["treedb-controlplane dr-recover"]; hasSub {
					flagsMap = subFlags
					exe = "treedb-controlplane dr-recover"
					flagStart++
				}
			}

			// Check every flag passed to this CLI binary.
			for j := flagStart; j < len(tokens); j++ {
				tok := tokens[j]
				if tok == "--" || tok == "&" {
					break
				}
				if !strings.HasPrefix(tok, "-") || tok == "-" {
					continue
				}
				rawFlag := strings.TrimLeft(tok, "-")
				name := rawFlag
				val := ""
				hasVal := false
				if eq := strings.IndexByte(rawFlag, '='); eq >= 0 {
					name = rawFlag[:eq]
					val = rawFlag[eq+1:]
					hasVal = true
				}
				if !flagsMap[name] {
					t.Errorf("%s:%d: CLI binary %q does not define flag %q (token %q)", docRel, cmd.lineNum, exe, "-"+name, tok)
					continue
				}
				verifiedFlags++

				// Extract next token value for value-bearing flags we validate semantically.
				if !hasVal && j+1 < len(tokens) && !strings.HasPrefix(tokens[j+1], "-") {
					val = tokens[j+1]
					hasVal = true
				}
				if exe == "treedb-node" && hasVal && !isPlaceholderVal(val) {
					switch name {
					case "mode":
						if _, err := node.ParseMode(val); err != nil {
							t.Errorf("%s:%d: treedb-node -mode %q invalid: %v", docRel, cmd.lineNum, val, err)
						}
					case "role":
						if _, err := node.ParseRole(val); err != nil {
							t.Errorf("%s:%d: treedb-node -role %q invalid: %v", docRel, cmd.lineNum, val, err)
						}
					case "db-profile":
						if _, err := node.ParseDBProfile(val); err != nil {
							t.Errorf("%s:%d: treedb-node -db-profile %q invalid: %v", docRel, cmd.lineNum, val, err)
						}
					case "objstore":
						if _, err := node.ParseObjStoreURI(val); err != nil {
							t.Errorf("%s:%d: treedb-node -objstore %q invalid: %v", docRel, cmd.lineNum, val, err)
						}
					}
				}
			}
		}
	}
	return verifiedFlags
}

func isPlaceholderVal(v string) bool {
	return v == "" || strings.ContainsAny(v, "<>$")
}

func splitShellSegments(line string) []string {
	var (
		out      []string
		cur      strings.Builder
		inSingle bool
		inDouble bool
	)
	for i := 0; i < len(line); i++ {
		c := line[i]
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			cur.WriteByte(c)
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			cur.WriteByte(c)
			continue
		}
		if !inSingle && !inDouble {
			if c == ';' || c == '|' {
				out = append(out, cur.String())
				cur.Reset()
				if c == '|' && i+1 < len(line) && line[i+1] == '|' {
					i++
				}
				continue
			}
			if c == '&' && i+1 < len(line) && line[i+1] == '&' {
				out = append(out, cur.String())
				cur.Reset()
				i++
				continue
			}
		}
		cur.WriteByte(c)
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}

func tokenizeShell(seg string) []string {
	var (
		tokens   []string
		cur      strings.Builder
		inSingle bool
		inDouble bool
	)
	flush := func() {
		if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
			cur.Reset()
		}
	}
	for i := 0; i < len(seg); i++ {
		c := seg[i]
		if c == '\'' && !inDouble {
			inSingle = !inSingle
			continue
		}
		if c == '"' && !inSingle {
			inDouble = !inDouble
			continue
		}
		if !inSingle && !inDouble && (c == ' ' || c == '\t') {
			flush()
			continue
		}
		cur.WriteByte(c)
	}
	flush()
	return tokens
}

func newSchemaTarget(schema string) (any, bool) {
	switch schema {
	case "node.NodeConfig":
		return new(node.NodeConfig), true
	case "node.SafekeeperServerConfig":
		return new(node.SafekeeperServerConfig), true
	case "node.AdminMountRequest":
		return new(node.AdminMountRequest), true
	case "node.AdminTransferLeaderRequest":
		return new(node.AdminTransferLeaderRequest), true
	case "node.AdminDrainRequest":
		return new(node.AdminDrainRequest), true
	case "node.AdminDemoteToColdRequest":
		return new(node.AdminDemoteToColdRequest), true
	case "node.AdminPromoteToHotRequest":
		return new(node.AdminPromoteToHotRequest), true
	case "node.JepsenReadRequest":
		return new(node.JepsenReadRequest), true
	case "node.JepsenWriteRequest":
		return new(node.JepsenWriteRequest), true
	case "node.JepsenDeleteRequest":
		return new(node.JepsenDeleteRequest), true
	case "node.JepsenCASRequest":
		return new(node.JepsenCASRequest), true
	case "node.QueryPlanHTTPRequest":
		return new(node.QueryPlanHTTPRequest), true
	case "node.QueryHybridHTTPRequest":
		return new(node.QueryHybridHTTPRequest), true
	case "node.AsyncCRDTWriteRequest":
		return new(node.AsyncCRDTWriteRequest), true
	case "node.AsyncCRDTMerkleRequest":
		return new(node.AsyncCRDTMerkleRequest), true
	case "controlplane.CreatePartitionRequest":
		return new(controlplane.CreatePartitionRequest), true
	case "controlplane.MigrateTierRequest":
		return new(controlplane.MigrateTierRequest), true
	case "controlplane.AutoBalancerConfig":
		return new(controlplane.AutoBalancerConfig), true
	case "controlplane.RangeLoadStats":
		return new(controlplane.RangeLoadStats), true
	case "controlplane.PlacementPolicy":
		return new(controlplane.PlacementPolicy), true
	case "controlplane.NodeInfo":
		return new(controlplane.NodeInfo), true
	case "dr.DREpochManifest":
		return new(dr.DREpochManifest), true
	case "dr.RangeDRManifest":
		return new(dr.RangeDRManifest), true
	case "virtuallog.RangeTieringPolicy":
		return new(virtuallog.RangeTieringPolicy), true
	case "virtuallog.RangeTierRecord":
		return new(virtuallog.RangeTierRecord), true
	default:
		return nil, false
	}
}

func decodeStrictJSON(schema, body string) error {
	dst, ok := newSchemaTarget(schema)
	if !ok {
		return errors.New("unknown JSON schema " + schema)
	}
	dec := json.NewDecoder(bytes.NewBufferString(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("trailing JSON data after root object")
	}
	return nil
}

func verifyJSONSnippet(t *testing.T, docRel string, blk fencedBlock) {
	t.Helper()
	if _, ok := newSchemaTarget(blk.schema); !ok {
		t.Errorf("%s:%d: unknown JSON schema annotation %q", docRel, blk.startLine, blk.schema)
		return
	}
	if err := decodeStrictJSON(blk.schema, blk.body); err != nil {
		t.Errorf("%s:%d: strict JSON decode into %s failed: %v", docRel, blk.startLine, blk.schema, err)
	}
}

type registeredRoute struct {
	methods map[string]bool // nil/empty means any method
	path    string
}

func extractRegisteredHTTPRoutes(t *testing.T, repoRoot string) []registeredRoute {
	t.Helper()
	dirs := []string{
		filepath.Join(repoRoot, "node"),
		filepath.Join(repoRoot, "controlplane"),
		filepath.Join(repoRoot, "cmd", "treedb-controlplane"),
	}
	fset := token.NewFileSet()
	var routes []registeredRoute

	// Also parse gateway/ so HandleGatewayForwardHTTP's r.Method guard is resolved.
	gatewayFuncs := parseDirFuncs(t, fset, filepath.Join(repoRoot, "gateway"))

	for _, dir := range dirs {
		files, dirFuncs := parseDirASTsAndFuncs(t, fset, dir)
		for _, fileAST := range files {
			ast.Inspect(fileAST, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok || len(call.Args) < 2 {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || (sel.Sel.Name != "HandleFunc" && sel.Sel.Name != "Handle") {
					return true
				}
				var pattern string
				switch arg := call.Args[0].(type) {
				case *ast.BasicLit:
					if arg.Kind == token.STRING {
						if unq, err := strconv.Unquote(arg.Value); err == nil {
							pattern = unq
						}
					}
				case *ast.SelectorExpr:
					if ident, ok := arg.X.(*ast.Ident); ok && ident.Name == "gateway" && arg.Sel.Name == "ForwardHTTPPath" {
						pattern = gateway.ForwardHTTPPath
					}
				}
				if pattern == "" || pattern == "/" {
					return true
				}
				var methods map[string]bool
				p := pattern
				if sp := strings.IndexByte(pattern, ' '); sp > 0 {
					m := strings.ToUpper(strings.TrimSpace(pattern[:sp]))
					p = strings.TrimSpace(pattern[sp+1:])
					methods = map[string]bool{m: true}
				} else {
					methods = inferHandlerMethods(call.Args[1], dirFuncs, gatewayFuncs)
				}
				routes = append(routes, registeredRoute{methods: methods, path: p})
				return true
			})
		}
	}
	return routes
}

func parseDirFuncs(t *testing.T, fset *token.FileSet, dir string) map[string]*ast.FuncDecl {
	t.Helper()
	_, funcs := parseDirASTsAndFuncs(t, fset, dir)
	return funcs
}

func parseDirASTsAndFuncs(t *testing.T, fset *token.FileSet, dir string) ([]*ast.File, map[string]*ast.FuncDecl) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %q: %v", dir, err)
	}
	var files []*ast.File
	funcs := make(map[string]*ast.FuncDecl)
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") || strings.HasSuffix(ent.Name(), "_test.go") {
			continue
		}
		full := filepath.Join(dir, ent.Name())
		fileAST, err := parser.ParseFile(fset, full, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", full, err)
		}
		files = append(files, fileAST)
		for _, decl := range fileAST.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name != nil && fn.Body != nil {
				funcs[fn.Name.Name] = fn
			}
		}
	}
	return files, funcs
}

func inferHandlerMethods(expr ast.Expr, dirFuncs, gatewayFuncs map[string]*ast.FuncDecl) map[string]bool {
	// Unwrap middleware calls such as n.rejectQueryOnlyWrite(n.handleJepsenWrite)
	// or s.withAdminAuth(s.handleOpenGroup).
	for {
		call, ok := expr.(*ast.CallExpr)
		if !ok || len(call.Args) != 1 {
			break
		}
		expr = call.Args[0]
	}
	var fnName string
	switch e := expr.(type) {
	case *ast.SelectorExpr:
		fnName = e.Sel.Name
	case *ast.Ident:
		fnName = e.Name
	case *ast.FuncLit:
		return extractMethodsFromBlock(e.Body, dirFuncs, 2)
	}
	if fnName == "" {
		return nil
	}
	if fn, ok := dirFuncs[fnName]; ok {
		return extractMethodsFromBlock(fn.Body, dirFuncs, 2)
	}
	if fn, ok := gatewayFuncs[fnName]; ok {
		return extractMethodsFromBlock(fn.Body, gatewayFuncs, 2)
	}
	return nil
}

func extractMethodsFromBlock(body *ast.BlockStmt, funcs map[string]*ast.FuncDecl, depth int) map[string]bool {
	if body == nil {
		return nil
	}
	methods := make(map[string]bool)
	ast.Inspect(body, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.BinaryExpr:
			if node.Op == token.NEQ || node.Op == token.EQL {
				if isReqMethodSelector(node.X) {
					if m, ok := httpMethodConst(node.Y); ok {
						methods[m] = true
					}
				} else if isReqMethodSelector(node.Y) {
					if m, ok := httpMethodConst(node.X); ok {
						methods[m] = true
					}
				}
			}
		case *ast.SwitchStmt:
			if isReqMethodSelector(node.Tag) {
				for _, stmt := range node.Body.List {
					cc, ok := stmt.(*ast.CaseClause)
					if !ok {
						continue
					}
					for _, ce := range cc.List {
						if m, ok := httpMethodConst(ce); ok {
							methods[m] = true
						}
					}
				}
			}
		}
		return true
	})
	if len(methods) > 0 || depth <= 0 {
		if len(methods) == 0 {
			return nil
		}
		return methods
	}
	// Follow 1-2 hops into delegate helper methods (e.g. handleTransferLeader -> handleTransferLeaderCommon).
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		var target string
		switch fun := call.Fun.(type) {
		case *ast.SelectorExpr:
			target = fun.Sel.Name
		case *ast.Ident:
			target = fun.Name
		}
		if fn, ok := funcs[target]; ok {
			for m := range extractMethodsFromBlock(fn.Body, funcs, depth-1) {
				methods[m] = true
			}
		}
		return true
	})
	if len(methods) == 0 {
		return nil
	}
	return methods
}

func isReqMethodSelector(expr ast.Expr) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	return ok && sel.Sel != nil && sel.Sel.Name == "Method"
}

func httpMethodConst(expr ast.Expr) (string, bool) {
	if sel, ok := expr.(*ast.SelectorExpr); ok {
		if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "http" {
			switch sel.Sel.Name {
			case "MethodGet":
				return "GET", true
			case "MethodPost":
				return "POST", true
			case "MethodPut":
				return "PUT", true
			case "MethodDelete":
				return "DELETE", true
			case "MethodPatch":
				return "PATCH", true
			case "MethodHead":
				return "HEAD", true
			}
		}
	}
	if lit, ok := expr.(*ast.BasicLit); ok && lit.Kind == token.STRING {
		if unq, err := strconv.Unquote(lit.Value); err == nil {
			switch strings.ToUpper(unq) {
			case "GET", "POST", "PUT", "DELETE", "PATCH", "HEAD":
				return strings.ToUpper(unq), true
			}
		}
	}
	return "", false
}

var (
	methodRouteRe = regexp.MustCompile(`\b(GET|POST|PUT|DELETE)\s+(/(?:v1|admin|kv|healthz)[a-zA-Z0-9_./{}-]*)`)
	urlRouteRe    = regexp.MustCompile(`https?://[^/\s"'` + "`" + `]+(/(?:v1|admin|kv|healthz)[a-zA-Z0-9_./{}-]*)`)
)

func verifyRoutesInText(
	t *testing.T,
	docRel string,
	baseLine int,
	text string,
	registered []registeredRoute,
	fromShell bool,
) (int, int) {
	t.Helper()
	verified := 0
	verifiedCurlJSON := 0
	if fromShell {
		// Join backslash-continued shell commands so curl -X/-d flags on
		// earlier/later lines stay attached to their target URL.
		type joinedCmd struct {
			lineNum int
			text    string
		}
		var cmds []joinedCmd
		var buf strings.Builder
		cmdStart := 0
		for i, raw := range strings.Split(text, "\n") {
			lineNum := baseLine + i
			trimmed := strings.TrimSpace(raw)
			if buf.Len() == 0 {
				if trimmed == "" || strings.HasPrefix(trimmed, "#") {
					continue
				}
				cmdStart = lineNum
			}
			if strings.HasSuffix(trimmed, `\`) {
				buf.WriteString(strings.TrimSuffix(trimmed, `\`))
				buf.WriteByte(' ')
				continue
			}
			buf.WriteString(trimmed)
			cmds = append(cmds, joinedCmd{lineNum: cmdStart, text: buf.String()})
			buf.Reset()
		}
		if buf.Len() > 0 {
			cmds = append(cmds, joinedCmd{lineNum: cmdStart, text: buf.String()})
		}
		for _, cmd := range cmds {
			for _, seg := range splitShellSegments(cmd.text) {
				method, dataBody := parseCurlHTTPMethodAndData(seg)
				for _, m := range urlRouteRe.FindAllStringSubmatch(seg, -1) {
					p := strings.TrimRight(m[1], `.,);'"`)
					if !routeMatchesRegistered(method, p, registered) {
						t.Errorf("%s:%d: documented HTTP route %q %q does not match any registered handler", docRel, cmd.lineNum, method, p)
						continue
					}
					verified++
					if ok, err := validateCurlJSONPayload(method, p, dataBody); err != nil {
						t.Errorf("%s:%d: inline curl JSON payload for %s %s invalid: %v", docRel, cmd.lineNum, method, p, err)
					} else if ok {
						verifiedCurlJSON++
					}
				}
			}
		}
		return verified, verifiedCurlJSON
	}
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		lineNum := baseLine + i
		for _, m := range methodRouteRe.FindAllStringSubmatch(line, -1) {
			method := m[1]
			p := strings.TrimRight(m[2], `.,);'"`+"`")
			if !routeMatchesRegistered(method, p, registered) {
				t.Errorf("%s:%d: documented HTTP route %q %q does not match any registered handler", docRel, lineNum, method, p)
				continue
			}
			verified++
		}
	}
	return verified, 0
}

func parseCurlHTTPMethodAndData(seg string) (method string, dataBody string) {
	tokens := tokenizeShell(seg)
	if len(tokens) == 0 {
		return "", ""
	}
	idx := 0
	for idx < len(tokens) && strings.Contains(tokens[idx], "=") && !strings.HasPrefix(tokens[idx], "-") {
		idx++
	}
	if idx >= len(tokens) || filepath.Base(tokens[idx]) != "curl" {
		return "", ""
	}
	explicitMethod := ""
	hasData := false
	for j := idx + 1; j < len(tokens); j++ {
		tok := tokens[j]
		switch {
		case tok == "-X" || tok == "--request":
			if j+1 < len(tokens) {
				explicitMethod = strings.ToUpper(strings.TrimSpace(tokens[j+1]))
				j++
			}
		case strings.HasPrefix(tok, "-X") && len(tok) > 2:
			explicitMethod = strings.ToUpper(strings.TrimSpace(tok[2:]))
		case strings.HasPrefix(tok, "--request="):
			explicitMethod = strings.ToUpper(strings.TrimSpace(strings.TrimPrefix(tok, "--request=")))
		case tok == "-d" || tok == "--data" || tok == "--data-raw" || tok == "--data-binary" || tok == "--data-urlencode":
			hasData = true
			if j+1 < len(tokens) {
				dataBody = tokens[j+1]
				j++
			}
		case strings.HasPrefix(tok, "-d") && len(tok) > 2:
			hasData = true
			dataBody = tok[2:]
		case strings.HasPrefix(tok, "--data="):
			hasData = true
			dataBody = strings.TrimPrefix(tok, "--data=")
		case strings.HasPrefix(tok, "--data-raw="):
			hasData = true
			dataBody = strings.TrimPrefix(tok, "--data-raw=")
		case strings.HasPrefix(tok, "--data-binary="):
			hasData = true
			dataBody = strings.TrimPrefix(tok, "--data-binary=")
		}
	}
	if explicitMethod != "" {
		return explicitMethod, dataBody
	}
	if hasData {
		return "POST", dataBody
	}
	return "GET", dataBody
}

var routeRequestSchemas = []struct {
	method  string
	pattern string
	schema  string
}{
	{"POST", "/v1/partitions", "controlplane.CreatePartitionRequest"},
	{"POST", "/v1/partitions/{id}/migrate", "controlplane.MigrateTierRequest"},
	{"POST", "/v1/partitions/{id}/migrate-tier", "controlplane.MigrateTierRequest"},
	{"POST", "/admin/transfer-leader", "node.AdminTransferLeaderRequest"},
	{"POST", "/v1/admin/transfer-leader", "node.AdminTransferLeaderRequest"},
	{"POST", "/admin/drain", "node.AdminDrainRequest"},
	{"POST", "/v1/admin/drain", "node.AdminDrainRequest"},
	{"POST", "/v1/admin/mount", "node.AdminMountRequest"},
	{"POST", "/v1/admin/demote-to-cold", "node.AdminDemoteToColdRequest"},
	{"POST", "/v1/admin/promote-to-hot", "node.AdminPromoteToHotRequest"},
	{"POST", "/v1/kv/read", "node.JepsenReadRequest"},
	{"POST", "/v1/kv/write", "node.JepsenWriteRequest"},
	{"POST", "/v1/kv/delete", "node.JepsenDeleteRequest"},
	{"POST", "/v1/kv/cas", "node.JepsenCASRequest"},
}

func validateCurlJSONPayload(method, docPath, dataBody string) (bool, error) {
	trimmed := strings.TrimSpace(dataBody)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return false, nil
	}
	if idx := strings.IndexByte(docPath, '?'); idx >= 0 {
		docPath = docPath[:idx]
	}
	for _, spec := range routeRequestSchemas {
		if spec.method == method && pathPatternMatches(spec.pattern, docPath) {
			if err := decodeStrictJSON(spec.schema, trimmed); err != nil {
				return true, err
			}
			return true, nil
		}
	}
	return false, nil
}

func routeMatchesRegistered(method, docPath string, registered []registeredRoute) bool {
	if idx := strings.IndexByte(docPath, '?'); idx >= 0 {
		docPath = docPath[:idx]
	}
	for _, reg := range registered {
		if len(reg.methods) > 0 && method != "" && !reg.methods[method] {
			continue
		}
		if pathPatternMatches(reg.path, docPath) {
			return true
		}
	}
	return false
}

func pathPatternMatches(regPattern, docPath string) bool {
	if regPattern == docPath {
		return true
	}
	// Go ServeMux subtree patterns end with "/" (e.g., "/kv/", "/v1/safekeeper/").
	if strings.HasSuffix(regPattern, "/") && strings.HasPrefix(docPath, regPattern) {
		return true
	}
	regParts := strings.Split(strings.Trim(regPattern, "/"), "/")
	docParts := strings.Split(strings.Trim(docPath, "/"), "/")
	if len(regParts) != len(docParts) {
		return false
	}
	for i := range regParts {
		rp, dp := regParts[i], docParts[i]
		if strings.HasPrefix(rp, "{") && strings.HasSuffix(rp, "}") {
			if dp == "" {
				return false
			}
			continue
		}
		if rp != dp {
			return false
		}
	}
	return true
}

var mdLinkRe = regexp.MustCompile(`\[[^\]]+\]\(([^)#\s]+)(?:#[^)]*)?\)`)

func checkMarkdownHeadingsAndLinks(t *testing.T, docRel, baseDir, stripped string) {
	t.Helper()
	for i, line := range strings.Split(stripped, "\n") {
		lineNum := i + 1
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") && strings.Contains(trimmed, "?") {
			t.Errorf("%s:%d: heading must be a direct statement without '?': %q", docRel, lineNum, trimmed)
		}
		for _, m := range mdLinkRe.FindAllStringSubmatch(line, -1) {
			target := m[1]
			if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") || strings.HasPrefix(target, "mailto:") {
				continue
			}
			resolved := filepath.Join(baseDir, filepath.FromSlash(target))
			if _, err := os.Stat(resolved); err != nil {
				t.Errorf("%s:%d: relative Markdown link %q does not resolve (%v)", docRel, lineNum, target, err)
			}
		}
	}
}

func TestSmokeTestHelpers_StrictValidation(t *testing.T) {
	docsDir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	routes := extractRegisteredHTTPRoutes(t, filepath.Dir(docsDir))

	// Path-only registrations must still enforce r.Method checks from handler ASTs.
	if !routeMatchesRegistered("POST", "/v1/admin/mount", routes) {
		t.Fatalf("expected POST /v1/admin/mount to match")
	}
	if routeMatchesRegistered("GET", "/v1/admin/mount", routes) {
		t.Fatalf("expected GET /v1/admin/mount to be rejected by inferred r.Method check")
	}
	if !routeMatchesRegistered("POST", "/v1/admin/drain", routes) {
		t.Fatalf("expected POST /v1/admin/drain to match")
	}
	if routeMatchesRegistered("GET", "/v1/admin/drain", routes) {
		t.Fatalf("expected GET /v1/admin/drain to be rejected by inferred r.Method check")
	}

	// Inline curl JSON payload validation catches typos with DisallowUnknownFields.
	method, body := parseCurlHTTPMethodAndData(`curl -sS -X POST http://127.0.0.1:7300/v1/partitions/orders-0/migrate -d '{"target_teir":"cold"}'`)
	if ok, err := validateCurlJSONPayload(method, "/v1/partitions/orders-0/migrate", body); !ok || err == nil {
		t.Fatalf("expected typo target_teir to fail strict curl JSON decode, got ok=%v err=%v", ok, err)
	}
	method, body = parseCurlHTTPMethodAndData(`curl -sS -X POST http://127.0.0.1:7300/v1/partitions/orders-0/migrate -d '{"target_tier":"cold"}'`)
	if ok, err := validateCurlJSONPayload(method, "/v1/partitions/orders-0/migrate", body); !ok || err != nil {
		t.Fatalf("expected valid MigrateTierRequest curl JSON payload to pass, got ok=%v err=%v", ok, err)
	}

	// CommonMark tilde and 4-backtick fences (with nested triple backticks) parse cleanly.
	sample := "# Title\n\n<!-- schema: controlplane.MigrateTierRequest -->\n~~~json\n{\"target_tier\":\"cold\"}\n~~~\n\n````sh\necho ```not-a-close```\n````\n"
	blocks, stripped := parseMarkdownFences(t, "sample.md", sample)
	if len(blocks) != 2 {
		t.Fatalf("expected 2 blocks from CommonMark fences, got %d", len(blocks))
	}
	if blocks[0].lang != "json" || blocks[0].schema != "controlplane.MigrateTierRequest" {
		t.Fatalf("unexpected first block: %+v", blocks[0])
	}
	if blocks[1].lang != "sh" || !strings.Contains(blocks[1].body, "```not-a-close```") {
		t.Fatalf("unexpected second block: %+v", blocks[1])
	}
	if strings.Contains(stripped, "target_tier") || strings.Contains(stripped, "not-a-close") {
		t.Fatalf("stripped markdown leaked fenced body: %q", stripped)
	}

	// Negative DDL and dr-recover flag checks ensure invalid docs fail closed.
	if _, err := gateway.ParseLocalityDDL("ALTER TABLE orders SET LOCALITY BOGUS"); err == nil {
		t.Fatalf("expected invalid locality DDL to fail")
	}
	if _, err := gateway.ParseAsyncConflictPolicyDDL("ALTER TABLE profiles SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (BOGUS)"); err == nil {
		t.Fatalf("expected invalid async conflict policy DDL to fail")
	}
	drFlags := extractDRRecoverFlags(t, filepath.Dir(docsDir))
	if drFlags["bogus-dr-flag"] {
		t.Fatalf("unexpected bogus-dr-flag in dr-recover flags")
	}
	if !drFlags["objstore-dr-mirror"] || !drFlags["dry-run"] || !drFlags["restore-dir"] || !drFlags["config"] {
		t.Fatalf("missing core dr-recover flags: %v", drFlags)
	}
	if _, _, err := validateDRRecoverURI("r2://only-account"); err == nil {
		t.Fatalf("expected malformed r2:// URI without bucket to fail")
	}
	if _, p, err := validateDRRecoverURI("s3://my-bucket/prefix"); err != nil || p != "prefix" {
		t.Fatalf("expected valid s3:// URI with derived prefix, got p=%q err=%v", p, err)
	}
	if _, p, err := validateDRRecoverURI("r2://acct123/my-bucket/prefix"); err != nil || p != "prefix" {
		t.Fatalf("expected valid r2:// URI with derived prefix, got p=%q err=%v", p, err)
	}
	// Env-backed s3:// and -config file invocations must be accepted without deprecated CLI secret flags.
	if err := validateDRRecoverCommandSemantics(map[string]string{
		"objstore-dr-mirror": "s3://dr-bucket/p",
		"dry-run":            "true",
	}, nil); err != nil {
		t.Fatalf("expected env-backed s3:// dr-recover to succeed without CLI secret flags, got %v", err)
	}
	if err := validateDRRecoverCommandSemantics(map[string]string{
		"config": "/etc/treedb/dr.json",
	}, nil); err != nil {
		t.Fatalf("expected -config dr-recover to succeed, got %v", err)
	}
	if err := validateDRRecoverCommandSemantics(map[string]string{
		"dry-run": "true",
	}, nil); err == nil {
		t.Fatalf("expected dr-recover without -objstore-dr-mirror and without -config to fail")
	}
	if err := validateDRRecoverCommandSemantics(map[string]string{
		"objstore-dr-mirror": "s3://dr-bucket/p",
		"dr-s3-secret-key":   "leaked",
		"dry-run":            "true",
	}, nil); err == nil {
		t.Fatalf("expected deprecated CLI secret flag in documented dr-recover command to fail")
	}
	if err := validateDRRecoverCommandSemantics(map[string]string{
		"objstore-dr-mirror": "file:///tmp/dr",
	}, nil); err == nil {
		t.Fatalf("expected dr-recover without -dry-run and without -restore-dir to fail")
	}
	if err := validateDRRecoverCommandSemantics(map[string]string{
		"objstore-dr-mirror": "file:///tmp/dr",
		"dry-run":            "true",
	}, []string{"extra-pos"}); err == nil {
		t.Fatalf("expected dr-recover with unexpected positional arg to fail")
	}
	// Thread #7: -- terminates flags and routes trailing tokens into positional args.
	if fv, pos, _, _, err := parseDRRecoverTokens([]string{"-objstore-dr-mirror=file:///tmp/dr", "-dry-run", "--", "extra-pos"}, drFlags); err != nil {
		t.Fatalf("parseDRRecoverTokens(-- extra-pos) unexpected parse error: %v", err)
	} else if len(pos) != 1 || pos[0] != "extra-pos" {
		t.Fatalf("expected positional [extra-pos] after --, got %v", pos)
	} else if serr := validateDRRecoverCommandSemantics(fv, pos); serr == nil {
		t.Fatalf("expected positional arg after -- to be rejected")
	}
	// Thread #8: missing value for value-bearing flag and malformed -dry-run=.
	if _, _, _, _, err := parseDRRecoverTokens([]string{"-objstore-dr-mirror=file:///tmp/dr", "-objstore"}, drFlags); err == nil {
		t.Fatalf("expected trailing -objstore without value to fail")
	}
	if _, _, _, _, err := parseDRRecoverTokens([]string{"-objstore", "-dry-run"}, drFlags); err == nil {
		t.Fatalf("expected -objstore followed immediately by -dry-run to fail")
	}
	if _, _, _, _, err := parseDRRecoverTokens([]string{"-objstore-dr-mirror=file:///tmp/dr", "-dry-run="}, drFlags); err == nil {
		t.Fatalf("expected -dry-run= with empty bool value to fail")
	}
	if _, _, hasDry, _, err := parseDRRecoverTokens([]string{"-objstore-dr-mirror=file:///tmp/dr", "-dry-run"}, drFlags); err != nil || !hasDry {
		t.Fatalf("expected bare -dry-run to succeed, got hasDry=%v err=%v", hasDry, err)
	}
	// Thread #9: conflicting -prefix / -objstore-prefix and conflicting DR URI prefix.
	if err := validateDRRecoverCommandSemantics(map[string]string{
		"objstore-dr-mirror": "file:///tmp/dr",
		"prefix":             "a",
		"objstore-prefix":    "b",
		"dry-run":            "true",
	}, nil); err == nil {
		t.Fatalf("expected conflicting -prefix and -objstore-prefix to fail")
	}
	if err := validateDRRecoverCommandSemantics(map[string]string{
		"objstore-dr-mirror": "s3://dr-bucket/cluster-a",
		"prefix":             "cluster-b",
		"dry-run":            "true",
	}, nil); err == nil {
		t.Fatalf("expected conflicting -prefix and DR URI derived prefix to fail")
	}
	if err := validateDRRecoverCommandSemantics(map[string]string{
		"objstore-dr-mirror": "s3://dr-bucket/cluster-a",
		"prefix":             "cluster-a",
		"dry-run":            "true",
	}, nil); err != nil {
		t.Fatalf("expected matching -prefix and DR URI derived prefix to pass, got %v", err)
	}
}

func TestDocs_SQLDDLAndDRCommandsParseCleanly(t *testing.T) {
	docsDir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	repoRoot := filepath.Dir(docsDir)

	// 1. Verify all 4 M4-M6 Markdown documents exist and are non-empty.
	docContents := make(map[string]string, len(m4m6DocFiles))
	for _, rel := range m4m6DocFiles {
		fullPath := filepath.Join(docsDir, rel)
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			t.Fatalf("required doc %q missing or unreadable: %v", rel, err)
		}
		if strings.TrimSpace(string(raw)) == "" {
			t.Fatalf("required doc %q is empty", rel)
		}
		docContents[rel] = string(raw)
	}

	// 2. Build the real treedb-controlplane binary and extract dr-recover flags.
	binDir := t.TempDir()
	cpBin := filepath.Join(binDir, "treedb-controlplane")
	buildCmd := exec.Command("go", "build", "-trimpath", "-o", cpBin, "./cmd/treedb-controlplane")
	buildCmd.Dir = repoRoot
	if raw, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build ./cmd/treedb-controlplane failed: %v\n%s", err, string(raw))
	}
	drFlags := extractDRRecoverFlags(t, repoRoot)

	// 3. Spin up an in-process DistributedPGServer backed by a real multi-shard TxnCoordinator.
	pgAddr, cleanupPG := startDocTestPGServer(t)
	defer cleanupPG()

	var (
		drRecoverCmds     int
		drRecoverFlags    int
		localityDDLs      int
		asyncConflictDDLs int
		guardrailChecks   int
		sqlTxnStmts       int
		beginIsoStmts     int
		asOfQueries       int
		forUpdateQueries  int
	)

	for _, rel := range m4m6DocFiles {
		blocks, _ := parseMarkdownFences(t, rel, docContents[rel])
		for _, blk := range blocks {
			switch blk.lang {
			case "sh", "bash", "shell":
				cmds, flags := verifyDRRecoverShellBlock(t, rel, blk, cpBin, drFlags)
				drRecoverCmds += cmds
				drRecoverFlags += flags
			case "sql":
				stmts := splitSQLStatements(blk.body)
				if len(stmts) == 0 {
					continue
				}
				// Use a fresh pgwire session per fenced SQL block so transaction state never leaks across blocks.
				var pgCli *docPGClient
				ensurePG := func() *docPGClient {
					if pgCli == nil {
						pgCli = dialDocPGClient(t, pgAddr)
					}
					return pgCli
				}
				closePG := func() {
					if pgCli != nil {
						_ = pgCli.SimpleQuery("ROLLBACK")
						_ = pgCli.Close()
						pgCli = nil
					}
				}
				for _, stmt := range stmts {
					upper := strings.ToUpper(strings.TrimSpace(stmt))
					switch {
					case gateway.IsCloneDatabaseDDL(stmt):
						if _, err := gateway.ParseCloneDatabaseDDL(stmt, time.Now().UTC()); err != nil {
							t.Errorf("%s:%d: gateway.ParseCloneDatabaseDDL(%q) failed: %v", rel, blk.startLine, stmt, err)
							continue
						}
					case strings.HasPrefix(upper, "ALTER TABLE") &&
						(strings.Contains(upper, "ASYNC ACTIVE_ACTIVE") || strings.Contains(upper, "ASYNC ACTIVE-ACTIVE")):
						if _, err := gateway.ParseAsyncConflictPolicyDDL(stmt); err != nil {
							t.Errorf("%s:%d: gateway.ParseAsyncConflictPolicyDDL(%q) failed: %v", rel, blk.startLine, stmt, err)
							continue
						}
						asyncConflictDDLs++
					case strings.HasPrefix(upper, "ALTER TABLE") || strings.HasPrefix(upper, "ALTER DATABASE"):
						if _, err := gateway.ParseLocalityDDL(stmt); err != nil {
							t.Errorf("%s:%d: gateway.ParseLocalityDDL(%q) failed: %v", rel, blk.startLine, stmt, err)
							continue
						}
						localityDDLs++
					default:
						if strings.HasPrefix(upper, "CREATE TABLE") {
							constraints := gateway.ExtractTableConstraintsFromCreateSQL(stmt)
							if constraints.TableName == "" {
								t.Errorf("%s:%d: ExtractTableConstraintsFromCreateSQL(%q) returned empty table name", rel, blk.startLine, stmt)
							}
							if rel == "async-active-active-crdts.md" {
								if len(constraints.ForeignKeys) == 0 || len(constraints.UniqueSecondaryIndexes) == 0 || len(constraints.StrictCheckConstraints) == 0 {
									t.Errorf("%s:%d: guardrail CREATE TABLE example must declare FOREIGN KEY/REFERENCES, secondary UNIQUE, and CHECK constraints; got fk=%v uniq=%v chk=%v",
										rel, blk.startLine, constraints.ForeignKeys, constraints.UniqueSecondaryIndexes, constraints.StrictCheckConstraints)
								} else {
									if gerr := gateway.ValidateAsyncConflictPolicyGuardrails(&constraints, false); !errors.Is(gerr, gateway.ErrConflictPolicyGuardrail) {
										t.Errorf("%s:%d: expected ErrConflictPolicyGuardrail with forced=false, got %v", rel, blk.startLine, gerr)
									}
									if gerr := gateway.ValidateAsyncConflictPolicyGuardrails(&constraints, true); gerr != nil {
										t.Errorf("%s:%d: expected forced=true guardrail override to succeed, got %v", rel, blk.startLine, gerr)
									}
									guardrailChecks++
								}
							}
						}
						if strings.HasPrefix(upper, "BEGIN") && strings.Contains(upper, "ISOLATION LEVEL") {
							beginIsoStmts++
						}
						if strings.Contains(upper, "AS OF SYSTEM TIME") {
							asOfQueries++
						}
						if strings.Contains(upper, "FOR UPDATE") {
							forUpdateQueries++
						}
						cli := ensurePG()
						if err := cli.SimpleQuery(stmt); err != nil {
							t.Errorf("%s:%d: pgwire execution of %q failed: %v", rel, blk.startLine, stmt, err)
							continue
						}
						sqlTxnStmts++
					}
				}
				closePG()
			}
		}
	}

	if drRecoverCmds < 1 || drRecoverFlags < 3 {
		t.Errorf("expected >=1 treedb-controlplane dr-recover command with >=3 flags across M4-M6 docs, got cmds=%d flags=%d", drRecoverCmds, drRecoverFlags)
	}
	if localityDDLs < 4 {
		t.Errorf("expected >=4 parsed locality/survival DDL statements across M4-M6 docs, got %d", localityDDLs)
	}
	if asyncConflictDDLs < 3 {
		t.Errorf("expected >=3 parsed async conflict policy DDL statements across M4-M6 docs, got %d", asyncConflictDDLs)
	}
	if beginIsoStmts < 2 {
		t.Errorf("expected >=2 BEGIN ISOLATION LEVEL statements across M4-M6 docs, got %d", beginIsoStmts)
	}
	if asOfQueries < 1 {
		t.Errorf("expected >=1 AS OF SYSTEM TIME query across M4-M6 docs, got %d", asOfQueries)
	}
	if forUpdateQueries < 1 {
		t.Errorf("expected >=1 SELECT ... FOR UPDATE query across M4-M6 docs, got %d", forUpdateQueries)
	}
	if guardrailChecks < 1 {
		t.Errorf("expected >=1 verified async active-active CREATE TABLE guardrail check in async-active-active-crdts.md, got %d", guardrailChecks)
	}

	t.Logf("verified M4-M6 docs: dr_recover_cmds=%d dr_recover_flags=%d locality_ddls=%d async_conflict_ddls=%d guardrail_checks=%d sql_txn_stmts=%d begin_iso=%d as_of=%d for_update=%d",
		drRecoverCmds, drRecoverFlags, localityDDLs, asyncConflictDDLs, guardrailChecks, sqlTxnStmts, beginIsoStmts, asOfQueries, forUpdateQueries)
}

func normDRPrefix(p string) string {
	return strings.Trim(strings.ReplaceAll(strings.TrimSpace(p), "\\", "/"), "/")
}

func validateDRRecoverURI(rawURI string) (string, string, error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return "", "", errors.New("empty object-store URI")
	}
	if !strings.Contains(trimmed, "://") {
		return "file", "", nil
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", "", fmt.Errorf("parse URI %q: %w", trimmed, err)
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "file":
		dir := u.Path
		if u.Host != "" {
			dir = filepath.Join(u.Host, dir)
		}
		if strings.TrimSpace(dir) == "" {
			return "", "", fmt.Errorf("empty file:// directory in %q", trimmed)
		}
		return "file", "", nil
	case "http", "https":
		if strings.TrimSpace(u.Host) == "" {
			return "", "", fmt.Errorf("missing host in %q", trimmed)
		}
		return scheme, "", nil
	case "s3":
		if strings.TrimSpace(u.Host) == "" {
			return "", "", fmt.Errorf("missing s3 bucket in %q", trimmed)
		}
		return "s3", strings.Trim(u.Path, "/"), nil
	case "r2":
		accountID := strings.TrimSpace(u.Host)
		parts := strings.SplitN(strings.Trim(u.Path, "/"), "/", 2)
		if accountID == "" || len(parts) == 0 || parts[0] == "" {
			return "", "", fmt.Errorf("expected r2://<account-id>/<bucket>[/<prefix>], got %q", trimmed)
		}
		derived := ""
		if len(parts) == 2 {
			derived = parts[1]
		}
		return "r2", derived, nil
	default:
		return "", "", fmt.Errorf("unsupported dr-recover URI scheme %q in %q", u.Scheme, trimmed)
	}
}

func validateDRRecoverCommandSemantics(flagVals map[string]string, positional []string) error {
	if len(positional) > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", positional)
	}
	pFlag := normDRPrefix(flagVals["prefix"])
	pAlias := normDRPrefix(flagVals["objstore-prefix"])
	if pFlag != "" && pAlias != "" && pFlag != pAlias {
		return fmt.Errorf("conflicting -prefix %q and -objstore-prefix %q", flagVals["prefix"], flagVals["objstore-prefix"])
	}
	effPrefix := pFlag
	if effPrefix == "" {
		effPrefix = pAlias
	}
	for _, dep := range []string{"s3-access-key", "s3-secret-key", "dr-s3-access-key", "dr-s3-secret-key"} {
		if strings.TrimSpace(flagVals[dep]) != "" {
			return fmt.Errorf("documented dr-recover command must not pass deprecated CLI secret flag -%s (CWE-214); use -config or env vars", dep)
		}
	}
	hasConfig := strings.TrimSpace(flagVals["config"]) != ""
	drURI := strings.TrimSpace(flagVals["objstore-dr-mirror"])
	if drURI == "" && !hasConfig {
		return errors.New("missing required -objstore-dr-mirror (or -config) flag")
	}
	if drURI != "" {
		_, drDerivedPrefix, err := validateDRRecoverURI(drURI)
		if err != nil {
			return fmt.Errorf("-objstore-dr-mirror: %w", err)
		}
		drDerivedNorm := normDRPrefix(drDerivedPrefix)
		if effPrefix != "" && drDerivedNorm != "" && effPrefix != drDerivedNorm {
			return fmt.Errorf("conflicting -prefix %q and DR URI prefix %q", effPrefix, drDerivedPrefix)
		}
	}
	if primURI := strings.TrimSpace(flagVals["objstore"]); primURI != "" {
		if _, _, err := validateDRRecoverURI(primURI); err != nil {
			return fmt.Errorf("-objstore: %w", err)
		}
	}
	dryRun := strings.EqualFold(strings.TrimSpace(flagVals["dry-run"]), "true")
	if !dryRun && !hasConfig && strings.TrimSpace(flagVals["restore-dir"]) == "" {
		return errors.New("-restore-dir is required unless -dry-run or -config is set")
	}
	return nil
}

func parseDRRecoverTokens(tokens []string, validDRFlags map[string]bool) (flagVals map[string]string, positional []string, hasDryRun bool, flagCount int, err error) {
	flagVals = make(map[string]string)
	for j := 0; j < len(tokens); j++ {
		tok := tokens[j]
		if tok == "&" {
			break
		}
		if tok == "--" {
			for k := j + 1; k < len(tokens); k++ {
				if tokens[k] == "&" {
					break
				}
				positional = append(positional, tokens[k])
			}
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			positional = append(positional, tok)
			continue
		}
		rawFlag := strings.TrimLeft(tok, "-")
		name := rawFlag
		val := ""
		hasEq := false
		if eq := strings.IndexByte(rawFlag, '='); eq >= 0 {
			name = rawFlag[:eq]
			val = rawFlag[eq+1:]
			hasEq = true
		}
		if !validDRFlags[name] {
			return nil, nil, false, flagCount, fmt.Errorf("treedb-controlplane dr-recover does not define flag %q (token %q)", "-"+name, tok)
		}
		flagCount++
		if name == "dry-run" {
			hasDryRun = true
			if !hasEq {
				flagVals[name] = "true"
				continue
			}
			parsedBool, berr := strconv.ParseBool(val)
			if berr != nil {
				return nil, nil, false, flagCount, fmt.Errorf("invalid boolean value %q for -dry-run: %v", val, berr)
			}
			flagVals[name] = strconv.FormatBool(parsedBool)
			continue
		}
		if !hasEq {
			if j+1 >= len(tokens) || tokens[j+1] == "&" || tokens[j+1] == "--" || (strings.HasPrefix(tokens[j+1], "-") && tokens[j+1] != "-") {
				return nil, nil, false, flagCount, fmt.Errorf("flag %q requires an argument", "-"+name)
			}
			val = tokens[j+1]
			j++
		}
		flagVals[name] = val
	}
	return flagVals, positional, hasDryRun, flagCount, nil
}

func verifyDRRecoverShellBlock(t *testing.T, docRel string, blk fencedBlock, cpBin string, validDRFlags map[string]bool) (int, int) {
	t.Helper()
	type joinedCmd struct {
		lineNum int
		text    string
	}
	var cmds []joinedCmd
	var buf strings.Builder
	cmdStart := 0
	for i, raw := range strings.Split(blk.body, "\n") {
		lineNum := blk.startLine + 1 + i
		trimmed := strings.TrimSpace(raw)
		if buf.Len() == 0 {
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			cmdStart = lineNum
		}
		if strings.HasSuffix(trimmed, `\`) {
			buf.WriteString(strings.TrimSuffix(trimmed, `\`))
			buf.WriteByte(' ')
			continue
		}
		buf.WriteString(trimmed)
		cmds = append(cmds, joinedCmd{lineNum: cmdStart, text: buf.String()})
		buf.Reset()
	}
	if buf.Len() > 0 {
		cmds = append(cmds, joinedCmd{lineNum: cmdStart, text: buf.String()})
	}

	cmdCount := 0
	flagCount := 0
	for _, cmd := range cmds {
		for _, seg := range splitShellSegments(cmd.text) {
			tokens := tokenizeShell(seg)
			idx := 0
			for idx < len(tokens) && strings.Contains(tokens[idx], "=") && !strings.HasPrefix(tokens[idx], "-") {
				idx++
			}
			if idx+1 >= len(tokens) || filepath.Base(tokens[idx]) != "treedb-controlplane" || tokens[idx+1] != "dr-recover" {
				continue
			}
			cmdCount++

			// Parse and validate documented flags + URIs + prefixes BEFORE substituting safe local temp paths for the compiled binary probe.
			flagVals, positional, hasDryRun, parsedFlags, parseErr := parseDRRecoverTokens(tokens[idx+2:], validDRFlags)
			flagCount += parsedFlags
			if parseErr != nil {
				t.Errorf("%s:%d: %v", docRel, cmd.lineNum, parseErr)
				continue
			}
			if err := validateDRRecoverCommandSemantics(flagVals, positional); err != nil {
				t.Errorf("%s:%d: treedb-controlplane dr-recover command invalid: %v", docRel, cmd.lineNum, err)
			}

			probeArgs := []string{"dr-recover"}
			for name, val := range flagVals {
				switch name {
				case "dry-run":
					probeArgs = append(probeArgs, "-dry-run="+val)
				case "config":
					probeMirror := filepath.Join(t.TempDir(), "probe-config-dr")
					if err := os.MkdirAll(probeMirror, 0o755); err != nil {
						t.Fatalf("mkdir probe-config-dr: %v", err)
					}
					cfgPath := filepath.Join(t.TempDir(), "probe-dr.json")
					cfgBytes := []byte(fmt.Sprintf(`{"objstore_dr_mirror":"file://%s","dry_run":true}`, filepath.ToSlash(probeMirror)))
					if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
						t.Fatalf("write probe config: %v", err)
					}
					probeArgs = append(probeArgs, "-config="+cfgPath)
				case "objstore", "objstore-dr-mirror":
					probeArgs = append(probeArgs, "-"+name+"=file://"+filepath.Join(t.TempDir(), "probe-"+name))
				case "restore-dir":
					probeArgs = append(probeArgs, "-restore-dir="+filepath.Join(t.TempDir(), "restore"))
				default:
					if val == "" || isPlaceholderVal(val) {
						probeArgs = append(probeArgs, "-"+name+"=probe")
					} else {
						probeArgs = append(probeArgs, "-"+name+"="+val)
					}
				}
			}
			if !hasDryRun {
				probeArgs = append(probeArgs, "-dry-run")
			}

			out, runErr := exec.Command(cpBin, probeArgs...).CombinedOutput()
			outStr := strings.TrimSpace(string(out))
			if runErr != nil {
				lower := strings.ToLower(outStr)
				// Never mask a config-load error behind the missing-epoch allowlist.
				if strings.Contains(lower, "open -config") || strings.Contains(lower, "decode -config") ||
					(!strings.Contains(lower, "read epoch manifest") &&
						!strings.Contains(lower, "not found") &&
						!strings.Contains(lower, "no such file or directory")) {
					t.Errorf("%s:%d: compiled treedb-controlplane dr-recover failed unexpectedly (%v): %s", docRel, cmd.lineNum, probeArgs, outStr)
				}
			}
		}
	}
	return cmdCount, flagCount
}

func splitSQLStatements(body string) []string {
	// Strip -- single-line comments outside single quotes, then split on ';'.
	var cleaned strings.Builder
	inSingle := false
	for i := 0; i < len(body); i++ {
		c := body[i]
		if c == '\'' {
			inSingle = !inSingle
			cleaned.WriteByte(c)
			continue
		}
		if !inSingle && c == '-' && i+1 < len(body) && body[i+1] == '-' {
			for i < len(body) && body[i] != '\n' {
				i++
			}
			cleaned.WriteByte('\n')
			continue
		}
		cleaned.WriteByte(c)
	}
	var out []string
	var cur strings.Builder
	inSingle = false
	s := cleaned.String()
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' {
			inSingle = !inSingle
			cur.WriteByte(c)
			continue
		}
		if !inSingle && c == ';' {
			if stmt := strings.TrimSpace(cur.String()); stmt != "" {
				out = append(out, stmt)
			}
			cur.Reset()
			continue
		}
		cur.WriteByte(c)
	}
	if stmt := strings.TrimSpace(cur.String()); stmt != "" {
		out = append(out, stmt)
	}
	return out
}

func startDocTestPGServer(t *testing.T) (string, func()) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "pg-db")
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileFast, dir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	mvccStore := mvcc.New(db)
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		_ = db.Close()
		t.Fatalf("hlc.NewClock: %v", err)
	}
	router := txn.NewLocalShardRouter(nil)
	boundaries := [][]byte{[]byte("sql/m")}
	var specs []txn.LocalRangeSpec
	for i := 0; i <= len(boundaries); i++ {
		var start, end []byte
		if i > 0 {
			start = boundaries[i-1]
		}
		if i < len(boundaries) {
			end = boundaries[i]
		}
		sid := fmt.Sprintf("shard-%d", i)
		st, err := txn.NewIntentStore(txn.IntentStoreConfig{
			DB:    db,
			MVCC:  mvccStore,
			Clock: clk,
			PushTxnFunc: func(ctx context.Context, pusher *txn.TxnRecord, targetAnchor []byte, targetID txn.TxnID, now hlc.Timestamp, ttl time.Duration) (txn.TxnRecord, error) {
				tsid, rerr := router.RouteKey(targetAnchor)
				if rerr != nil {
					return txn.TxnRecord{}, rerr
				}
				return router.PushTxnRecord(ctx, tsid, pusher, targetAnchor, targetID, now, ttl)
			},
			OwnsAnchorFunc: func(anchorKey []byte) bool {
				tsid, rerr := router.RouteKey(anchorKey)
				return rerr == nil && tsid == sid
			},
		})
		if err != nil {
			_ = db.Close()
			t.Fatalf("NewIntentStore: %v", err)
		}
		specs = append(specs, txn.LocalRangeSpec{ID: sid, Start: start, End: end, Store: st})
	}
	if err := router.SetRanges(specs); err != nil {
		_ = db.Close()
		t.Fatalf("SetRanges: %v", err)
	}
	coord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{RPC: router, Clock: clk})
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewTxnCoordinator: %v", err)
	}
	pgSrv, sqlDB, err := gateway.NewDistributedPGServer(coord)
	if err != nil {
		coord.Close()
		_ = db.Close()
		t.Fatalf("NewDistributedPGServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = pgSrv.Close()
		_ = sqlDB.Close()
		coord.Close()
		_ = db.Close()
		t.Fatalf("listen pgwire: %v", err)
	}
	go func() { _ = pgSrv.Serve(ln) }()
	cleanup := func() {
		_ = pgSrv.Close()
		_ = ln.Close()
		_ = sqlDB.Close()
		coord.Close()
		_ = db.Close()
	}
	return ln.Addr().String(), cleanup
}

type docPGClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func dialDocPGClient(t *testing.T, addr string) *docPGClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial pgwire %s: %v", addr, err)
	}
	c := &docPGClient{
		conn: conn,
		r:    bufio.NewReaderSize(conn, 32<<10),
		w:    bufio.NewWriterSize(conn, 32<<10),
	}
	var payload bytes.Buffer
	_ = binary.Write(&payload, binary.BigEndian, uint32(196608))
	payload.WriteString("user\x00treedb\x00database\x00treedb\x00\x00")
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(4+payload.Len()))
	if _, err := c.w.Write(hdr[:]); err != nil {
		_ = conn.Close()
		t.Fatalf("pg startup hdr: %v", err)
	}
	if _, err := c.w.Write(payload.Bytes()); err != nil {
		_ = conn.Close()
		t.Fatalf("pg startup payload: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		_ = conn.Close()
		t.Fatalf("pg startup flush: %v", err)
	}
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			_ = conn.Close()
			t.Fatalf("pg startup read: %v", err)
		}
		if msgType == 'E' {
			_ = conn.Close()
			t.Fatalf("pg startup error: %s", parseDocPGError(body))
		}
		if msgType == 'Z' {
			return c
		}
	}
}

func (c *docPGClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_, _ = c.w.Write([]byte{'X', 0, 0, 0, 4})
	_ = c.w.Flush()
	return c.conn.Close()
}

func (c *docPGClient) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, err
	}
	length := int(binary.BigEndian.Uint32(hdr[1:5]))
	if length < 4 {
		return 0, nil, fmt.Errorf("invalid pg message length %d", length)
	}
	body := make([]byte, length-4)
	if len(body) > 0 {
		if _, err := io.ReadFull(c.r, body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], body, nil
}

func parseDocPGError(body []byte) string {
	var parts []string
	for len(body) > 0 {
		code := body[0]
		if code == 0 {
			break
		}
		body = body[1:]
		nul := bytes.IndexByte(body, 0)
		if nul < 0 {
			break
		}
		val := string(body[:nul])
		body = body[nul+1:]
		if code == 'C' || code == 'M' {
			parts = append(parts, fmt.Sprintf("%c=%s", code, val))
		}
	}
	return strings.Join(parts, " ")
}

func (c *docPGClient) SimpleQuery(sql string) error {
	var hdr [5]byte
	hdr[0] = 'Q'
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(sql)+1))
	if _, err := c.w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := c.w.WriteString(sql); err != nil {
		return err
	}
	if err := c.w.WriteByte(0); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}
	var queryErr error
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			return err
		}
		if msgType == 'E' {
			queryErr = errors.New(parseDocPGError(body))
		}
		if msgType == 'Z' {
			return queryErr
		}
	}
}
