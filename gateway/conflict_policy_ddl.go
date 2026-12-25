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

// ExtractTableConstraintsFromCreateSQL scans CREATE TABLE DDL for FOREIGN KEY, secondary UNIQUE, and CHECK constraints.
func ExtractTableConstraintsFromCreateSQL(createDDL string) TableSchemaConstraints {
	var out TableSchemaConstraints
	openIdx, closeIdx := strings.IndexByte(createDDL, '('), strings.LastIndexByte(createDDL, ')')
	if openIdx <= 0 || closeIdx <= openIdx {
		return out
	}
	if fields := strings.Fields(createDDL[:openIdx]); len(fields) >= 3 {
		out.TableName = strings.ToLower(unquoteDDLIdent(fields[len(fields)-1]))
	}
	for _, clause := range splitTopLevelCommas(createDDL[openIdx+1 : closeIdx]) {
		clean := strings.TrimSpace(clause)
		if clean == "" {
			continue
		}
		upper := strings.ToUpper(clean)
		if hasSQLKeyword(upper, "FOREIGN KEY") || hasSQLKeyword(upper, "REFERENCES") {
			out.ForeignKeys = append(out.ForeignKeys, clean)
		}
		if hasSQLKeyword(upper, "UNIQUE") && !hasSQLKeyword(upper, "PRIMARY KEY") {
			out.UniqueSecondaryIndexes = append(out.UniqueSecondaryIndexes, clean)
		}
		if hasSQLKeyword(upper, "CHECK") {
			out.StrictCheckConstraints = append(out.StrictCheckConstraints, clean)
		}
	}
	return out
}

// ApplyAsyncConflictPolicyDDL parses ddl, enforces guardrails, and persists into _meta via CAS.
func ApplyAsyncConflictPolicyDDL(ctx context.Context, store controlplane.MetadataStore, schema *TableSchemaConstraints, ddl string) (*AsyncConflictPolicy, error) {
	pol, err := ParseAsyncConflictPolicyDDL(ddl)
	if err != nil {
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
	if err := ValidateAsyncConflictPolicyGuardrails(opts.Schema, opts.Force); err != nil {
		return nil, err
	}
	target := coll
	if db := strings.TrimSpace(opts.Database); db != "" {
		target = db + "." + coll
	}
	return persistAsyncConflictPolicyCAS(ctx, store, AsyncConflictPolicy{
		Target: target, Policy: policy, Regions: append([]string(nil), opts.Regions...), Forced: opts.Force,
	})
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

func hasSQLKeyword(upper, kw string) bool {
	isIdent := func(c byte) bool { return (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' }
	for off := 0; off <= len(upper)-len(kw); {
		idx := strings.Index(upper[off:], kw)
		if idx < 0 {
			return false
		}
		pos := off + idx
		leftOK := pos == 0 || !isIdent(upper[pos-1])
		rightOK := pos+len(kw) == len(upper) || !isIdent(upper[pos+len(kw)])
		if leftOK && rightOK {
			return true
		}
		off = pos + 1
	}
	return false
}

func splitParenTokens(tokens []string) []string {
	out := make([]string, 0, len(tokens))
	for _, tok := range tokens {
		for len(tok) > 1 && tok[0] == '(' {
			out, tok = append(out, "("), tok[1:]
		}
		trailing := 0
		for len(tok) > 1 && tok[len(tok)-1] == ')' {
			trailing, tok = trailing+1, tok[:len(tok)-1]
		}
		if tok != "" {
			out = append(out, tok)
		}
		for i := 0; i < trailing; i++ {
			out = append(out, ")")
		}
	}
	return out
}

func splitTopLevelCommas(s string) []string {
	var parts []string
	depth, start := 0, 0
	var quote byte
	for i := 0; i < len(s); i++ {
		if quote != 0 {
			if s[i] == quote {
				quote = 0
			}
			continue
		}
		switch s[i] {
		case '\'', '"':
			quote = s[i]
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
