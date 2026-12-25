package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/asyncmm"
	"github.com/tree-db/treedb-distributed/controlplane"
)

const (
	asyncPolicyTargetPrefix    = "asyncmm:"
	asyncReadConsistencyPrefix = "async_active_active:"
)

var (
	// ErrConflictPolicyGuardrail is returned fail-closed when a table/collection
	// declares FOREIGN KEY, secondary UNIQUE, or strict CHECK constraints without FORCE.
	ErrConflictPolicyGuardrail = errors.New("gateway: async active-active conflict policy guardrail violation")
	// ErrInvalidConflictPolicy indicates a malformed or unsupported conflict policy.
	ErrInvalidConflictPolicy = errors.New("gateway: invalid async active-active conflict policy")
)

// TableSchemaConstraints describes strict relational invariants checked fail-closed.
type TableSchemaConstraints struct {
	TableName              string
	ForeignKeys            []string
	UniqueSecondaryIndexes []string
	StrictCheckConstraints []string
}

// AsyncConflictPolicy is the persisted opt-in conflict resolution configuration.
type AsyncConflictPolicy struct {
	Target    string
	Policy    asyncmm.ConflictPolicy
	Regions   []string
	Forced    bool
	Version   uint64
	UpdatedAt time.Time
}

// CollectionConflictPolicyOptions configures MongoDB/NativeWire opt-in conflict policies.
type CollectionConflictPolicyOptions struct {
	Database, Collection, Policy string
	Regions                      []string
	Force                        bool
	Schema                       *TableSchemaConstraints
}

// ParseAsyncConflictPolicyDDL parses:
// ALTER TABLE <table> SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW | LWW_FIELD | CRDT) [FORCE]
func ParseAsyncConflictPolicyDDL(ddl string) (*AsyncConflictPolicy, error) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(ddl), ";"))
	if trimmed == "" {
		return nil, sqlSyntaxErr("empty async conflict policy DDL statement")
	}
	rawTokens, err := tokenizeLocalityDDL(trimmed)
	if err != nil {
		return nil, err
	}
	tokens := splitParenTokens(rawTokens)
	if len(tokens) < 10 ||
		!strings.EqualFold(tokens[0], "ALTER") || !strings.EqualFold(tokens[1], "TABLE") ||
		!strings.EqualFold(tokens[3], "SET") || !strings.EqualFold(tokens[4], "LOCALITY") ||
		!strings.EqualFold(tokens[5], "ASYNC") ||
		(!strings.EqualFold(tokens[6], "ACTIVE_ACTIVE") && !strings.EqualFold(tokens[6], "ACTIVE-ACTIVE")) ||
		!strings.EqualFold(tokens[7], "CONFLICT") || !strings.EqualFold(tokens[8], "POLICY") {
		return nil, sqlSyntaxErr("expected ALTER TABLE <table> SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (LWW_ROW | LWW_FIELD | CRDT) [FORCE]")
	}
	tableName := strings.ToLower(unquoteDDLIdent(tokens[2]))
	if tableName == "" {
		return nil, sqlSyntaxErr("ALTER TABLE requires a non-empty table name")
	}
	idx, hasOpen := 9, false
	if idx < len(tokens) && tokens[idx] == "(" {
		hasOpen, idx = true, idx+1
	}
	if idx >= len(tokens) {
		return nil, sqlSyntaxErr("CONFLICT POLICY requires LWW_ROW, LWW_FIELD, or CRDT")
	}
	policy, err := asyncmm.ParseConflictPolicy(unquoteDDLIdent(tokens[idx]))
	if err != nil {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateInvalidParameter, Message: fmt.Sprintf("%v: %v", ErrInvalidConflictPolicy, err)}
	}
	idx++
	if hasOpen {
		if idx >= len(tokens) || tokens[idx] != ")" {
			return nil, sqlSyntaxErr("unclosed '(' in CONFLICT POLICY clause")
		}
		idx++
	}
	forced := false
	for idx < len(tokens) {
		switch strings.ToUpper(tokens[idx]) {
		case "FORCE":
			if forced {
				return nil, sqlSyntaxErr("duplicate FORCE clause")
			}
			forced, idx = true, idx+1
		case "WITH":
			if idx+1 < len(tokens) && strings.EqualFold(tokens[idx+1], "FORCE") && !forced {
				forced, idx = true, idx+2
				continue
			}
			return nil, sqlSyntaxErr(fmt.Sprintf("unexpected trailing clause %q", strings.Join(tokens[idx:], " ")))
		default:
			return nil, sqlSyntaxErr(fmt.Sprintf("unexpected trailing clause %q", strings.Join(tokens[idx:], " ")))
		}
	}
	return &AsyncConflictPolicy{Target: tableName, Policy: policy, Forced: forced}, nil
}

// ValidateAsyncConflictPolicyGuardrails fails closed on FOREIGN KEY, secondary UNIQUE, or CHECK unless forced.
func ValidateAsyncConflictPolicyGuardrails(schema *TableSchemaConstraints, forced bool) error {
	if schema == nil || forced {
		return nil
	}
	var reasons []string
	if len(schema.ForeignKeys) > 0 {
		reasons = append(reasons, fmt.Sprintf("FOREIGN KEY constraint(s) [%s]", strings.Join(schema.ForeignKeys, ", ")))
	}
	if len(schema.UniqueSecondaryIndexes) > 0 {
		reasons = append(reasons, fmt.Sprintf("secondary UNIQUE index(es) [%s]", strings.Join(schema.UniqueSecondaryIndexes, ", ")))
	}
	if len(schema.StrictCheckConstraints) > 0 {
		reasons = append(reasons, fmt.Sprintf("strict CHECK constraint(s) [%s]", strings.Join(schema.StrictCheckConstraints, ", ")))
	}
	if len(reasons) == 0 {
		return nil
	}
	tbl := schema.TableName
	if tbl == "" {
		tbl = "<target>"
	}
	return fmt.Errorf("%w: table %q declares %s; async active-active multi-master only guarantees eventual convergence on primary-key CRDT/LWW state (pass FORCE to explicitly override)",
		ErrConflictPolicyGuardrail, tbl, strings.Join(reasons, "; "))
}

// ExtractTableConstraintsFromCreateSQL lexes CREATE TABLE DDL (stripping SQL
// comments and string literals before matching keyword sequences) to extract
// FOREIGN KEY / REFERENCES, secondary UNIQUE, and CHECK constraints fail-closed.
func ExtractTableConstraintsFromCreateSQL(createDDL string) TableSchemaConstraints {
	var out TableSchemaConstraints
	sanitized := stripSQLCommentsAndLiterals(createDDL)
	openIdx, closeIdx, tableName := findCreateTableBody(sanitized)
	if openIdx < 0 || closeIdx <= openIdx {
		return out
	}
	out.TableName = tableName
	for _, clause := range splitTopLevelCommas(sanitized[openIdx+1 : closeIdx]) {
		clean := strings.TrimSpace(clause)
		if clean == "" {
			continue
		}
		toks := sqlUpperWordTokens(clean)
		if hasTokenSeq(toks, "FOREIGN", "KEY") || hasTokenSeq(toks, "REFERENCES") {
			out.ForeignKeys = append(out.ForeignKeys, clean)
		}
		if hasTokenSeq(toks, "UNIQUE") && !hasTokenSeq(toks, "PRIMARY", "KEY") {
			out.UniqueSecondaryIndexes = append(out.UniqueSecondaryIndexes, clean)
		}
		if hasTokenSeq(toks, "CHECK") {
			out.StrictCheckConstraints = append(out.StrictCheckConstraints, clean)
		}
	}
	return out
}

// ApplyAsyncConflictPolicyDDL parses ddl, verifies schema/target match and
// enforces fail-closed guardrails, and persists into _meta via CAS.
func ApplyAsyncConflictPolicyDDL(ctx context.Context, store controlplane.MetadataStore, schema *TableSchemaConstraints, ddl string) (*AsyncConflictPolicy, error) {
	pol, err := ParseAsyncConflictPolicyDDL(ddl)
	if err != nil {
		return nil, err
	}
	if err := validateSchemaTargetMatch(schema, pol.Target, ""); err != nil {
		return nil, err
	}
	if err := ValidateAsyncConflictPolicyGuardrails(schema, pol.Forced); err != nil {
		return nil, err
	}
	return persistAsyncConflictPolicyCAS(ctx, store, *pol)
}

// ApplyCollectionConflictPolicy validates MongoDB/NativeWire conflict policy options and persists via CAS.
func ApplyCollectionConflictPolicy(ctx context.Context, store controlplane.MetadataStore, opts CollectionConflictPolicyOptions) (*AsyncConflictPolicy, error) {
	coll := strings.TrimSpace(opts.Collection)
	if coll == "" {
		return nil, fmt.Errorf("%w: collection name is empty", ErrInvalidConflictPolicy)
	}
	policy, err := asyncmm.ParseConflictPolicy(opts.Policy)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConflictPolicy, err)
	}
	target := coll
	if db := strings.TrimSpace(opts.Database); db != "" {
		target = db + "." + coll
	}
	if err := validateSchemaTargetMatch(opts.Schema, target, coll); err != nil {
		return nil, err
	}
	if err := ValidateAsyncConflictPolicyGuardrails(opts.Schema, opts.Force); err != nil {
		return nil, err
	}
	return persistAsyncConflictPolicyCAS(ctx, store, AsyncConflictPolicy{
		Target: target, Policy: policy, Regions: append([]string(nil), opts.Regions...), Forced: opts.Force,
	})
}

func validateSchemaTargetMatch(schema *TableSchemaConstraints, target, altName string) error {
	if schema == nil || strings.TrimSpace(schema.TableName) == "" {
		return nil
	}
	schemaNorm := strings.ToLower(unquoteDDLIdent(schema.TableName))
	targetNorm := strings.ToLower(strings.TrimSpace(target))
	altNorm := strings.ToLower(strings.TrimSpace(altName))
	if schemaNorm != targetNorm && (altNorm == "" || schemaNorm != altNorm) {
		return fmt.Errorf("%w: schema constraints belong to %q, not target %q", ErrInvalidConflictPolicy, schema.TableName, target)
	}
	return nil
}

// GetAsyncConflictPolicy loads the persisted opt-in AsyncConflictPolicy for target.
func GetAsyncConflictPolicy(ctx context.Context, store controlplane.MetadataStore, target string) (*AsyncConflictPolicy, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: metadata store is nil", controlplane.ErrInvalidArgument)
	}
	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: target is empty", controlplane.ErrInvalidArgument)
	}
	st, _, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	raw := st.PlacementPolicies[asyncPolicyTargetPrefix+trimmed]
	if raw == nil {
		return nil, fmt.Errorf("%w: async conflict policy %q", controlplane.ErrNotFound, trimmed)
	}
	pol, forced, err := decodeAsyncReadConsistency(raw.ReadConsistency)
	if err != nil {
		return nil, err
	}
	return &AsyncConflictPolicy{
		Target: trimmed, Policy: pol, Regions: append([]string(nil), raw.Regions...),
		Forced: forced, Version: raw.Version, UpdatedAt: raw.UpdatedAt,
	}, nil
}

// IsAsyncActiveActive reports whether target explicitly opted into async active-active (default: false / strict ACID).
func IsAsyncActiveActive(ctx context.Context, store controlplane.MetadataStore, target string) (bool, error) {
	_, err := GetAsyncConflictPolicy(ctx, store, target)
	if err != nil {
		if errors.Is(err, controlplane.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func persistAsyncConflictPolicyCAS(ctx context.Context, store controlplane.MetadataStore, pol AsyncConflictPolicy) (*AsyncConflictPolicy, error) {
	target := strings.TrimSpace(pol.Target)
	cpPol, err := (controlplane.PlacementPolicy{
		Target: asyncPolicyTargetPrefix + target, Mode: controlplane.PlacementModeGlobal,
		SurvivalGoal: controlplane.SurvivalGoalZone, Regions: append([]string(nil), pol.Regions...),
		ReadConsistency: encodeAsyncReadConsistency(pol.Policy, pol.Forced),
	}).Normalized()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConflictPolicy, err)
	}
	saved, err := persistPlacementPolicyCAS(ctx, store, cpPol)
	if err != nil {
		return nil, err
	}
	return &AsyncConflictPolicy{
		Target: target, Policy: pol.Policy, Regions: append([]string(nil), saved.Regions...),
		Forced: pol.Forced, Version: saved.Version, UpdatedAt: saved.UpdatedAt,
	}, nil
}

func encodeAsyncReadConsistency(pol asyncmm.ConflictPolicy, forced bool) string {
	if forced {
		return asyncReadConsistencyPrefix + strings.ToLower(string(pol)) + ":force"
	}
	return asyncReadConsistencyPrefix + strings.ToLower(string(pol))
}

func decodeAsyncReadConsistency(raw string) (asyncmm.ConflictPolicy, bool, error) {
	if !strings.HasPrefix(raw, asyncReadConsistencyPrefix) {
		return "", false, fmt.Errorf("%w: malformed persisted policy %q", ErrInvalidConflictPolicy, raw)
	}
	body := strings.TrimPrefix(raw, asyncReadConsistencyPrefix)
	forced := strings.HasSuffix(body, ":force")
	pol, err := asyncmm.ParseConflictPolicy(strings.TrimSuffix(body, ":force"))
	if err != nil {
		return "", false, fmt.Errorf("%w: %v", ErrInvalidConflictPolicy, err)
	}
	return pol, forced, nil
}

// stripSQLCommentsAndLiterals strips SQL `--` and `/* ... */` comments (replacing
// them with spaces) and replaces single-quoted string literals (handling `”`
// escapes) with empty `”` placeholders while preserving double-quoted identifiers.
func stripSQLCommentsAndLiterals(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		switch {
		case s[i] == '-' && i+1 < len(s) && s[i+1] == '-':
			b.WriteByte(' ')
			i += 2
			for i < len(s) && s[i] != '\n' {
				i++
			}
		case s[i] == '/' && i+1 < len(s) && s[i+1] == '*':
			b.WriteByte(' ')
			i += 2
			depth := 1
			for i < len(s) && depth > 0 {
				if s[i] == '/' && i+1 < len(s) && s[i+1] == '*' {
					depth++
					i += 2
				} else if s[i] == '*' && i+1 < len(s) && s[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
		case s[i] == '\'':
			b.WriteString("''")
			i++
			for i < len(s) {
				if s[i] == '\'' {
					if i+1 < len(s) && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
		case s[i] == '"':
			b.WriteByte('"')
			i++
			for i < len(s) {
				c := s[i]
				b.WriteByte(c)
				i++
				if c == '"' {
					if i < len(s) && s[i] == '"' {
						b.WriteByte('"')
						i++
						continue
					}
					break
				}
			}
		default:
			b.WriteByte(s[i])
			i++
		}
	}
	return b.String()
}

// findCreateTableBody locates CREATE [...] TABLE [IF NOT EXISTS] <name> (...)
// and returns the balanced opening/closing paren indices and normalized table name.
func findCreateTableBody(sanitized string) (openIdx, closeIdx int, tableName string) {
	openIdx = -1
	inQuote := false
	for i := 0; i < len(sanitized); i++ {
		if sanitized[i] == '"' {
			if inQuote && i+1 < len(sanitized) && sanitized[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if !inQuote && sanitized[i] == '(' {
			openIdx = i
			break
		}
	}
	if openIdx <= 0 {
		return -1, -1, ""
	}
	headerTokens, err := tokenizeLocalityDDL(strings.TrimSpace(sanitized[:openIdx]))
	if err != nil || len(headerTokens) < 3 {
		return -1, -1, ""
	}
	tableIdx := -1
	for i, tok := range headerTokens {
		if strings.EqualFold(tok, "TABLE") {
			tableIdx = i
			break
		}
	}
	if tableIdx < 0 || tableIdx+1 >= len(headerTokens) {
		return -1, -1, ""
	}
	tableName = strings.ToLower(unquoteDDLIdent(headerTokens[len(headerTokens)-1]))

	depth := 0
	inQuote = false
	for i := openIdx; i < len(sanitized); i++ {
		c := sanitized[i]
		if c == '"' {
			if inQuote && i+1 < len(sanitized) && sanitized[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if inQuote {
			continue
		}
		if c == '(' {
			depth++
		} else if c == ')' {
			depth--
			if depth == 0 {
				return openIdx, i, tableName
			}
		}
	}
	return -1, -1, ""
}

func sqlUpperWordTokens(s string) []string {
	var out []string
	var cur strings.Builder
	inQuote := false
	flush := func() {
		if cur.Len() > 0 {
			out = append(out, strings.ToUpper(cur.String()))
			cur.Reset()
		}
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQuote {
			if c == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					continue
				}
				inQuote = false
			}
			continue
		}
		if c == '"' {
			flush()
			out = append(out, `""`) // placeholder so quoted ident cannot fuse adjacent keywords
			inQuote = true
			continue
		}
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
			cur.WriteByte(c)
		} else {
			flush()
			if c == '(' || c == ')' || c == ',' {
				out = append(out, string(c))
			}
		}
	}
	flush()
	return out
}

func hasTokenSeq(tokens []string, seq ...string) bool {
	if len(seq) == 0 || len(tokens) < len(seq) {
		return false
	}
	for i := 0; i <= len(tokens)-len(seq); i++ {
		match := true
		for j, want := range seq {
			if tokens[i+j] != want {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// splitParenTokens splits unquoted '(' and ')' characters anywhere inside
// tokens so both "POLICY (LWW_ROW)" and "POLICY(LWW_ROW)" tokenize identically.
func splitParenTokens(tokens []string) []string {
	out := make([]string, 0, len(tokens))
	for _, tok := range tokens {
		var cur strings.Builder
		var quote byte
		for i := 0; i < len(tok); i++ {
			c := tok[i]
			if quote != 0 {
				cur.WriteByte(c)
				if c == quote {
					quote = 0
				}
				continue
			}
			if c == '\'' || c == '"' {
				quote = c
				cur.WriteByte(c)
				continue
			}
			if c == '(' || c == ')' {
				if cur.Len() > 0 {
					out = append(out, cur.String())
					cur.Reset()
				}
				out = append(out, string(c))
				continue
			}
			cur.WriteByte(c)
		}
		if cur.Len() > 0 {
			out = append(out, cur.String())
		}
	}
	return out
}

func splitTopLevelCommas(s string) []string {
	var parts []string
	depth, start := 0, 0
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				if i+1 < len(s) && s[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"':
			quote = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts, start = append(parts, s[start:i]), i+1
			}
		}
	}
	return append(parts, s[start:])
}
