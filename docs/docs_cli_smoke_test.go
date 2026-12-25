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

	for _, rel := range requiredDocFiles {
		content := docContents[rel]
		baseDir := filepath.Dir(filepath.Join(docsDir, rel))

		checkMarkdownHeadingsAndLinks(t, rel, baseDir, content)

		blocks := extractFencedCodeBlocks(t, rel, content)
		for _, blk := range blocks {
			switch blk.lang {
			case "sh", "bash", "shell":
				verifiedFlagsTotal += verifyShellBlock(t, rel, blk, validFlags, binaryCounts)
				verifiedRoutesTotal += verifyRoutesInText(t, rel, blk.startLine+1, blk.body, registeredRoutes, true)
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
		verifiedRoutesTotal += verifyRoutesInText(t, rel, 1, stripFencedBlocks(content), registeredRoutes, false)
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
	if len(schemaCounts) < 3 {
		t.Errorf("expected at least 3 distinct strict JSON config/request schemas verified across docs, got %d (%v)", len(schemaCounts), schemaCounts)
	}

	t.Logf("verified docs: files=%d cli_invocations=%v flags=%d http_routes=%d json_schemas=%v",
		len(requiredDocFiles), binaryCounts, verifiedFlagsTotal, verifiedRoutesTotal, schemaCounts)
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

var (
	fenceOpenRe  = regexp.MustCompile("^```([a-zA-Z0-9_-]*)\\s*$")
	schemaHintRe = regexp.MustCompile(`^<!--\s*schema:\s*([a-zA-Z0-9_.-]+)\s*-->$`)
)

func extractFencedCodeBlocks(t *testing.T, docRel, content string) []fencedBlock {
	t.Helper()
	lines := strings.Split(content, "\n")
	var (
		blocks        []fencedBlock
		inBlock       bool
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
				continue
			}
			if m := fenceOpenRe.FindStringSubmatch(trimmed); m != nil {
				inBlock = true
				cur = fencedBlock{
					lang:      strings.ToLower(m[1]),
					schema:    pendingSchema,
					startLine: lineNum,
				}
				bodyLines = nil
				pendingSchema = ""
				continue
			}
			if trimmed != "" {
				pendingSchema = ""
			}
			continue
		}
		if trimmed == "```" {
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
	return blocks
}

func stripFencedBlocks(content string) string {
	lines := strings.Split(content, "\n")
	var out []string
	inBlock := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !inBlock && fenceOpenRe.MatchString(trimmed) {
			inBlock = true
			out = append(out, "")
			continue
		}
		if inBlock {
			if trimmed == "```" {
				inBlock = false
			}
			out = append(out, "")
			continue
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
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

func verifyJSONSnippet(t *testing.T, docRel string, blk fencedBlock) {
	t.Helper()
	var dst any
	switch blk.schema {
	case "node.NodeConfig":
		dst = new(node.NodeConfig)
	case "node.SafekeeperServerConfig":
		dst = new(node.SafekeeperServerConfig)
	case "node.AdminMountRequest":
		dst = new(node.AdminMountRequest)
	case "node.AdminTransferLeaderRequest":
		dst = new(node.AdminTransferLeaderRequest)
	case "node.AdminDrainRequest":
		dst = new(node.AdminDrainRequest)
	case "node.AdminDemoteToColdRequest":
		dst = new(node.AdminDemoteToColdRequest)
	case "node.AdminPromoteToHotRequest":
		dst = new(node.AdminPromoteToHotRequest)
	case "controlplane.CreatePartitionRequest":
		dst = new(controlplane.CreatePartitionRequest)
	case "controlplane.MigrateTierRequest":
		dst = new(controlplane.MigrateTierRequest)
	case "controlplane.AutoBalancerConfig":
		dst = new(controlplane.AutoBalancerConfig)
	case "controlplane.RangeLoadStats":
		dst = new(controlplane.RangeLoadStats)
	case "virtuallog.RangeTieringPolicy":
		dst = new(virtuallog.RangeTieringPolicy)
	case "virtuallog.RangeTierRecord":
		dst = new(virtuallog.RangeTierRecord)
	default:
		t.Errorf("%s:%d: unknown JSON schema annotation %q", docRel, blk.startLine, blk.schema)
		return
	}

	dec := json.NewDecoder(bytes.NewBufferString(blk.body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		t.Errorf("%s:%d: strict JSON decode into %s failed: %v", docRel, blk.startLine, blk.schema, err)
		return
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		t.Errorf("%s:%d: trailing JSON data after %s object (err=%v)", docRel, blk.startLine, blk.schema, err)
	}
}

type registeredRoute struct {
	method string // "" means any method
	path   string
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

	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read dir %q: %v", dir, err)
		}
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") || strings.HasSuffix(ent.Name(), "_test.go") {
				continue
			}
			full := filepath.Join(dir, ent.Name())
			fileAST, err := parser.ParseFile(fset, full, nil, 0)
			if err != nil {
				t.Fatalf("parse %s: %v", full, err)
			}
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
				method := ""
				p := pattern
				if sp := strings.IndexByte(pattern, ' '); sp > 0 {
					method = strings.ToUpper(strings.TrimSpace(pattern[:sp]))
					p = strings.TrimSpace(pattern[sp+1:])
				}
				routes = append(routes, registeredRoute{method: method, path: p})
				return true
			})
		}
	}
	return routes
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
) int {
	t.Helper()
	verified := 0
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
				method := parseCurlHTTPMethod(seg)
				for _, m := range urlRouteRe.FindAllStringSubmatch(seg, -1) {
					p := strings.TrimRight(m[1], `.,);'"`)
					if !routeMatchesRegistered(method, p, registered) {
						t.Errorf("%s:%d: documented HTTP route %q %q does not match any registered handler", docRel, cmd.lineNum, method, p)
						continue
					}
					verified++
				}
			}
		}
		return verified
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
	return verified
}

func parseCurlHTTPMethod(seg string) string {
	tokens := tokenizeShell(seg)
	if len(tokens) == 0 {
		return ""
	}
	idx := 0
	for idx < len(tokens) && strings.Contains(tokens[idx], "=") && !strings.HasPrefix(tokens[idx], "-") {
		idx++
	}
	if idx >= len(tokens) || filepath.Base(tokens[idx]) != "curl" {
		return ""
	}
	hasData := false
	for j := idx + 1; j < len(tokens); j++ {
		tok := tokens[j]
		switch {
		case tok == "-X" || tok == "--request":
			if j+1 < len(tokens) {
				return strings.ToUpper(strings.TrimSpace(tokens[j+1]))
			}
		case strings.HasPrefix(tok, "-X") && len(tok) > 2:
			return strings.ToUpper(strings.TrimSpace(tok[2:]))
		case strings.HasPrefix(tok, "--request="):
			return strings.ToUpper(strings.TrimSpace(strings.TrimPrefix(tok, "--request=")))
		case tok == "-d" || tok == "--data" || tok == "--data-raw" || tok == "--data-binary" || tok == "--data-urlencode" ||
			strings.HasPrefix(tok, "-d") || strings.HasPrefix(tok, "--data="):
			hasData = true
		}
	}
	if hasData {
		return "POST"
	}
	return "GET"
}

func routeMatchesRegistered(method, docPath string, registered []registeredRoute) bool {
	if idx := strings.IndexByte(docPath, '?'); idx >= 0 {
		docPath = docPath[:idx]
	}
	for _, reg := range registered {
		if reg.method != "" && method != "" && reg.method != method {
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

func checkMarkdownHeadingsAndLinks(t *testing.T, docRel, baseDir, content string) {
	t.Helper()
	stripped := stripFencedBlocks(content)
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
