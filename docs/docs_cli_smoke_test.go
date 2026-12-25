package docs_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

var requiredDocFiles = []string{
	"../README.md",
	"architecture.md",
	"multi-protocol-ha-mtls.md",
	"sharding-and-autobalancing.md",
	"s3-r2-cold-tiering.md",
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

	// 1. Verify all 5 required Markdown documents exist and are non-empty.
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
			t.Errorf("expected at least one documented CLI command invoking %q across the 5 docs", bin)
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
	return out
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

			// Check every flag passed to this CLI binary.
			for j := idx + 1; j < len(tokens); j++ {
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
	case "controlplane.CreatePartitionRequest":
		return new(controlplane.CreatePartitionRequest), true
	case "controlplane.MigrateTierRequest":
		return new(controlplane.MigrateTierRequest), true
	case "controlplane.AutoBalancerConfig":
		return new(controlplane.AutoBalancerConfig), true
	case "controlplane.RangeLoadStats":
		return new(controlplane.RangeLoadStats), true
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
}
