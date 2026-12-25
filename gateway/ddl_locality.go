package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
)

const maxPolicyCASRetries = 16

// CollectionPlacementOptions declares multi-region placement metadata for
// MongoDB and NativeWire collections.
type CollectionPlacementOptions struct {
	Database           string
	Collection         string
	Mode               controlplane.PlacementMode
	SurvivalGoal       controlplane.SurvivalGoal
	PrimaryRegion      string
	SecondaryRegion    string
	WitnessRegion      string
	Regions            []string
	RegionColumn       string
	RowRegionKeyPrefix string
}

// ParseLocalityDDL parses declarative SQL locality and survival DDL:
//   - ALTER TABLE <t> SET LOCALITY REGIONAL IN <region>
//   - ALTER TABLE <t> SET LOCALITY REGIONAL BY ROW [AS <col>]
//   - ALTER TABLE <t> SET LOCALITY GLOBAL
//   - ALTER TABLE <t> SET LOCALITY MULTI REGION [SURVIVE REGION FAILURE]
//   - ALTER DATABASE <db> SURVIVE {ZONE | REGION} FAILURE
func ParseLocalityDDL(ddl string) (*controlplane.PlacementPolicy, error) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(ddl), ";"))
	if trimmed == "" {
		return nil, sqlSyntaxErr("empty locality DDL statement")
	}
	tokens, err := tokenizeLocalityDDL(trimmed)
	if err != nil {
		return nil, err
	}
	if len(tokens) < 4 || !strings.EqualFold(tokens[0], "ALTER") {
		return nil, sqlSyntaxErr("expected ALTER TABLE or ALTER DATABASE locality DDL")
	}
	switch strings.ToUpper(tokens[1]) {
	case "TABLE":
		return parseAlterTableLocality(tokens[2:])
	case "DATABASE":
		return parseAlterDatabaseSurvive(tokens[2:])
	default:
		return nil, sqlSyntaxErr("expected ALTER TABLE or ALTER DATABASE locality DDL")
	}
}

func parseAlterTableLocality(tokens []string) (*controlplane.PlacementPolicy, error) {
	if len(tokens) < 4 || !strings.EqualFold(tokens[1], "SET") || !strings.EqualFold(tokens[2], "LOCALITY") {
		return nil, sqlSyntaxErr("expected ALTER TABLE <table> SET LOCALITY <mode>")
	}
	tableName := strings.ToLower(unquoteDDLIdent(tokens[0]))
	if tableName == "" {
		return nil, sqlSyntaxErr("ALTER TABLE requires a non-empty table name")
	}
	pol := controlplane.PlacementPolicy{Target: tableName}
	rest := tokens[3:]

	switch strings.ToUpper(rest[0]) {
	case "REGIONAL":
		if len(rest) >= 2 && strings.EqualFold(rest[1], "IN") {
			if len(rest) < 3 {
				return nil, sqlSyntaxErr("REGIONAL IN requires a region name")
			}
			pol.Mode = controlplane.PlacementModeRegional
			pol.SurvivalGoal = controlplane.SurvivalGoalZone
			pol.PrimaryRegion = unquoteDDLIdent(rest[2])
			if pol.PrimaryRegion == "" {
				return nil, sqlSyntaxErr("REGIONAL IN requires a non-empty region name")
			}
			if err := validateTrailingSurvive(rest[3:], controlplane.SurvivalGoalZone); err != nil {
				return nil, err
			}
		} else if len(rest) >= 3 && strings.EqualFold(rest[1], "BY") && strings.EqualFold(rest[2], "ROW") {
			pol.Mode = controlplane.PlacementModeRegionalByRow
			pol.SurvivalGoal = controlplane.SurvivalGoalZone
			pol.RegionColumn = "region"
			tail := rest[3:]
			if len(tail) > 0 && strings.EqualFold(tail[0], "AS") {
				if len(tail) < 2 {
					return nil, sqlSyntaxErr("REGIONAL BY ROW AS requires a column name")
				}
				pol.RegionColumn = unquoteDDLIdent(tail[1])
				if pol.RegionColumn == "" {
					return nil, sqlSyntaxErr("REGIONAL BY ROW AS requires a non-empty column name")
				}
				tail = tail[2:]
			}
			if err := validateTrailingSurvive(tail, controlplane.SurvivalGoalZone); err != nil {
				return nil, err
			}
		} else {
			return nil, sqlSyntaxErr("expected REGIONAL IN <region> or REGIONAL BY ROW [AS <col>]")
		}
	case "GLOBAL":
		if len(rest) > 1 {
			return nil, sqlSyntaxErr("unexpected trailing tokens after GLOBAL")
		}
		pol.Mode = controlplane.PlacementModeGlobal
		pol.SurvivalGoal = controlplane.SurvivalGoalZone
	case "MULTI", "MULTI-REGION", "MULTI_REGION":
		tail := rest[1:]
		if strings.EqualFold(rest[0], "MULTI") {
			if len(tail) == 0 || !strings.EqualFold(tail[0], "REGION") {
				return nil, sqlSyntaxErr("expected MULTI REGION")
			}
			tail = tail[1:]
		}
		pol.Mode = controlplane.PlacementModeMultiRegion
		pol.SurvivalGoal = controlplane.SurvivalGoalRegion
		if err := validateTrailingSurvive(tail, controlplane.SurvivalGoalRegion); err != nil {
			return nil, err
		}
	default:
		return nil, sqlSyntaxErr(fmt.Sprintf("unsupported locality mode %q", rest[0]))
	}

	norm, err := pol.Normalized()
	if err != nil {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateInvalidParameter, Message: err.Error()}
	}
	return &norm, nil
}

func parseAlterDatabaseSurvive(tokens []string) (*controlplane.PlacementPolicy, error) {
	if len(tokens) != 4 || !strings.EqualFold(tokens[1], "SURVIVE") || !strings.EqualFold(tokens[3], "FAILURE") {
		return nil, sqlSyntaxErr("expected ALTER DATABASE <db> SURVIVE {ZONE | REGION} FAILURE")
	}
	dbName := strings.ToLower(unquoteDDLIdent(tokens[0]))
	if dbName == "" {
		return nil, sqlSyntaxErr("ALTER DATABASE requires a non-empty database name")
	}
	pol := controlplane.PlacementPolicy{Target: "db:" + dbName}
	switch strings.ToUpper(tokens[2]) {
	case "ZONE":
		pol.Mode, pol.SurvivalGoal = controlplane.PlacementModeRegional, controlplane.SurvivalGoalZone
	case "REGION":
		pol.Mode, pol.SurvivalGoal = controlplane.PlacementModeMultiRegion, controlplane.SurvivalGoalRegion
	default:
		return nil, sqlSyntaxErr(fmt.Sprintf("unsupported survival goal %q (expected ZONE or REGION)", tokens[2]))
	}
	norm, err := pol.Normalized()
	if err != nil {
		return nil, &tdbsql.SQLStateError{Code: pgwire.SQLStateInvalidParameter, Message: err.Error()}
	}
	return &norm, nil
}

func validateTrailingSurvive(tail []string, want controlplane.SurvivalGoal) error {
	if len(tail) == 0 {
		return nil
	}
	if len(tail) == 3 && strings.EqualFold(tail[0], "SURVIVE") &&
		strings.EqualFold(tail[1], string(want)) && strings.EqualFold(tail[2], "FAILURE") {
		return nil
	}
	return sqlSyntaxErr(fmt.Sprintf("unexpected trailing clause %q", strings.Join(tail, " ")))
}

// ApplyLocalityDDL parses ddl and atomically persists the PlacementPolicy into
// _meta via MetadataStore.CompareAndSwap without blocking in-flight OLTP writes.
func ApplyLocalityDDL(ctx context.Context, store controlplane.MetadataStore, ddl string) (*controlplane.PlacementPolicy, error) {
	pol, err := ParseLocalityDDL(ddl)
	if err != nil {
		return nil, err
	}
	return persistPlacementPolicyCAS(ctx, store, *pol)
}

// ApplyCollectionPlacementPolicy validates MongoDB/NativeWire collection
// placement metadata and persists it atomically via _meta CAS.
func ApplyCollectionPlacementPolicy(ctx context.Context, store controlplane.MetadataStore, opts CollectionPlacementOptions) (*controlplane.PlacementPolicy, error) {
	coll := strings.TrimSpace(opts.Collection)
	if coll == "" {
		return nil, fmt.Errorf("%w: collection name is empty", controlplane.ErrInvalidPlacementPolicy)
	}
	target := coll
	if db := strings.TrimSpace(opts.Database); db != "" {
		target = db + "." + coll
	}
	norm, err := (controlplane.PlacementPolicy{
		Target:             target,
		Mode:               opts.Mode,
		SurvivalGoal:       opts.SurvivalGoal,
		PrimaryRegion:      strings.TrimSpace(opts.PrimaryRegion),
		SecondaryRegion:    strings.TrimSpace(opts.SecondaryRegion),
		WitnessRegion:      strings.TrimSpace(opts.WitnessRegion),
		Regions:            append([]string(nil), opts.Regions...),
		RegionColumn:       strings.TrimSpace(opts.RegionColumn),
		RowRegionKeyPrefix: strings.TrimSpace(opts.RowRegionKeyPrefix),
	}).Normalized()
	if err != nil {
		return nil, err
	}
	return persistPlacementPolicyCAS(ctx, store, norm)
}

// GetPlacementPolicy loads the persisted PlacementPolicy for target from _meta.
func GetPlacementPolicy(ctx context.Context, store controlplane.MetadataStore, target string) (*controlplane.PlacementPolicy, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: metadata store is nil", controlplane.ErrInvalidArgument)
	}
	st, _, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	pol := st.PlacementPolicies[strings.TrimSpace(target)]
	if pol == nil {
		return nil, fmt.Errorf("%w: placement policy %q", controlplane.ErrNotFound, target)
	}
	return pol.Clone(), nil
}

func persistPlacementPolicyCAS(ctx context.Context, store controlplane.MetadataStore, policy controlplane.PlacementPolicy) (*controlplane.PlacementPolicy, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if store == nil {
		return nil, fmt.Errorf("%w: metadata store is nil", controlplane.ErrInvalidArgument)
	}
	for attempt := 0; attempt < maxPolicyCASRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		st, tok, err := store.Load(ctx)
		if err != nil {
			if errors.Is(err, controlplane.ErrNotFound) {
				st, tok = controlplane.NewClusterState(), ""
			} else {
				return nil, err
			}
		}
		if len(st.Nodes) > 0 && (policy.Mode == controlplane.PlacementModeMultiRegion || policy.SurvivalGoal == controlplane.SurvivalGoalRegion) {
			if nReg := controlplane.CountHealthyRegions(st); nReg < 3 {
				return nil, fmt.Errorf("%w: SURVIVE REGION requires >= 3 distinct healthy regions, found %d", controlplane.ErrInsufficientRegions, nReg)
			}
		}
		next := st.Clone()
		if next.PlacementPolicies == nil {
			next.PlacementPolicies = make(map[string]*controlplane.PlacementPolicy, 1)
		}
		saved := policy
		if prev := next.PlacementPolicies[saved.Target]; prev != nil {
			saved.Version = prev.Version + 1
		} else {
			saved.Version = 1
		}
		now := time.Now().UTC()
		saved.UpdatedAt = now
		next.PlacementPolicies[saved.Target] = saved.Clone()
		next.Version++
		next.UpdatedAt = now

		if _, err := store.CompareAndSwap(ctx, tok, next); err != nil {
			if errors.Is(err, controlplane.ErrConflict) {
				continue
			}
			return nil, err
		}
		return saved.Clone(), nil
	}
	return nil, fmt.Errorf("%w: exceeded %d CAS retries updating placement policy %q", controlplane.ErrConflict, maxPolicyCASRetries, policy.Target)
}

func tokenizeLocalityDDL(s string) ([]string, error) {
	var tokens []string
	var cur strings.Builder
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			cur.WriteByte(c)
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"':
			quote = c
			cur.WriteByte(c)
		case ' ', '\t', '\n', '\r':
			if cur.Len() > 0 {
				tokens = append(tokens, cur.String())
				cur.Reset()
			}
		default:
			cur.WriteByte(c)
		}
	}
	if quote != 0 {
		return nil, sqlSyntaxErr("unterminated quoted string in locality DDL")
	}
	if cur.Len() > 0 {
		tokens = append(tokens, cur.String())
	}
	return tokens, nil
}

func unquoteDDLIdent(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	// Split on unquoted '.' so schema-qualified quoted identifiers like
	// `"shop"."orders"` unquote cleanly per segment.
	var segs []string
	var cur strings.Builder
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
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
		if c == '.' {
			segs = append(segs, cur.String())
			cur.Reset()
			continue
		}
		cur.WriteByte(c)
	}
	segs = append(segs, cur.String())

	out := make([]string, len(segs))
	for i, seg := range segs {
		seg = strings.TrimSpace(seg)
		if len(seg) >= 2 && ((seg[0] == '\'' && seg[len(seg)-1] == '\'') || (seg[0] == '"' && seg[len(seg)-1] == '"')) {
			seg = seg[1 : len(seg)-1]
		}
		if seg == "" {
			return ""
		}
		out[i] = seg
	}
	return strings.Join(out, ".")
}

func sqlSyntaxErr(msg string) error {
	return &tdbsql.SQLStateError{Code: pgwire.SQLStateSyntaxError, Message: msg}
}
