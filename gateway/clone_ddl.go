package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"treedb.dev/protocol/pgwire"
	tdbsql "treedb.dev/sql"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
)

const (
	sqlStateInvalidDatetimeFormat = "22007"
	sqlStateDuplicateDatabase     = "42P04"
	sqlStateInvalidCatalogName    = "3D000"
)

// CloneDatabaseDDL represents a parsed SQL zero-copy database branch statement:
//
//	CLONE DATABASE <src> TO <dst> [AS OF SYSTEM TIME '<timestamp>']
type CloneDatabaseDDL struct {
	SourceDB string
	TargetDB string
	AsOfHLC  hlc.Timestamp
}

type wrappedSQLStateError struct {
	sqlErr *tdbsql.SQLStateError
	cause  error
}

func (e *wrappedSQLStateError) Error() string {
	return e.sqlErr.Error()
}

func (e *wrappedSQLStateError) Unwrap() []error {
	if e.cause == nil {
		return []error{e.sqlErr}
	}
	return []error{e.sqlErr, e.cause}
}

func wrapSQLState(code, msg string, cause error) error {
	return &wrappedSQLStateError{
		sqlErr: &tdbsql.SQLStateError{Code: code, Message: msg},
		cause:  cause,
	}
}

func stripLeadingSQLCommentsAndSpace(s string) string {
	for {
		s = strings.TrimSpace(s)
		if strings.HasPrefix(s, "--") {
			idx := strings.IndexByte(s, '\n')
			if idx < 0 {
				return ""
			}
			s = s[idx+1:]
			continue
		}
		if strings.HasPrefix(s, "/*") {
			end := strings.Index(s[2:], "*/")
			if end < 0 {
				return ""
			}
			s = s[2+end+2:]
			continue
		}
		return s
	}
}

// IsCloneDatabaseDDL reports whether query begins with "CLONE DATABASE"
// (ignoring leading whitespace and SQL comments).
func IsCloneDatabaseDDL(query string) bool {
	s := stripLeadingSQLCommentsAndSpace(query)
	if len(s) < len("CLONE DATABASE") {
		return false
	}
	fields := strings.Fields(s)
	return len(fields) >= 2 &&
		strings.EqualFold(fields[0], "CLONE") &&
		strings.EqualFold(strings.TrimSuffix(fields[1], ";"), "DATABASE")
}

func isValidCloneDBIdent(id string) bool {
	if id == "" || id == "." || id == ".." {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if i == 0 {
			if !isAlphaNum {
				return false
			}
			continue
		}
		if !isAlphaNum && c != '.' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func parseCloneIdentToken(tok string) (string, error) {
	t := strings.TrimSpace(tok)
	if t == "" {
		return "", sqlSyntaxErr("empty database identifier in CLONE DATABASE")
	}
	if len(t) >= 2 && t[0] == '"' && t[len(t)-1] == '"' {
		t = t[1 : len(t)-1]
	} else if strings.HasPrefix(t, "'") || strings.HasPrefix(t, "\"") {
		return "", sqlSyntaxErr(fmt.Sprintf("invalid quoted database identifier %q", tok))
	}
	if !isValidCloneDBIdent(t) {
		return "", sqlSyntaxErr(fmt.Sprintf("invalid database identifier %q", tok))
	}
	return t, nil
}

var (
	unixEpochUTC  = time.Unix(0, 0).UTC()
	maxHLCWallUTC = time.Unix(0, math.MaxInt64).UTC()
)

func timeToBoundedHLCWall(t time.Time, raw string) (int64, error) {
	u := t.UTC()
	if !u.After(unixEpochUTC) || u.After(maxHLCWallUTC) {
		return 0, &tdbsql.SQLStateError{
			Code:    sqlStateInvalidDatetimeFormat,
			Message: fmt.Sprintf("AS OF SYSTEM TIME %q is out of int64-nanosecond HLC range (must be in (1970-01-01T00:00:00Z, 2262-04-11T23:47:16.854775807Z])", raw),
		}
	}
	return u.UnixNano(), nil
}

func parseCloneSystemTime(tok string, now time.Time) (hlc.Timestamp, error) {
	t := strings.TrimSpace(tok)
	if len(t) < 2 || t[0] != '\'' || t[len(t)-1] != '\'' {
		return hlc.Timestamp{}, sqlSyntaxErr("AS OF SYSTEM TIME requires a single-quoted timestamp literal")
	}
	lit := strings.TrimSpace(t[1 : len(t)-1])
	if lit == "" {
		return hlc.Timestamp{}, &tdbsql.SQLStateError{
			Code:    sqlStateInvalidDatetimeFormat,
			Message: "AS OF SYSTEM TIME literal must not be empty",
		}
	}

	// 1. Canonical HLC "<wall_ns>,<logical>".
	if strings.Contains(lit, ",") {
		parts := strings.Split(lit, ",")
		if len(parts) != 2 {
			return hlc.Timestamp{}, &tdbsql.SQLStateError{
				Code:    sqlStateInvalidDatetimeFormat,
				Message: fmt.Sprintf("invalid HLC timestamp %q (expected '<wall_ns>,<logical>')", lit),
			}
		}
		wall, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
		if err != nil || wall <= 0 {
			return hlc.Timestamp{}, &tdbsql.SQLStateError{
				Code:    sqlStateInvalidDatetimeFormat,
				Message: fmt.Sprintf("invalid HLC wall time in %q", lit),
			}
		}
		logical, err := strconv.ParseUint(strings.TrimSpace(parts[1]), 10, 32)
		if err != nil || logical > math.MaxUint32 {
			return hlc.Timestamp{}, &tdbsql.SQLStateError{
				Code:    sqlStateInvalidDatetimeFormat,
				Message: fmt.Sprintf("invalid HLC logical counter in %q", lit),
			}
		}
		return hlc.Timestamp{WallTime: wall, Logical: uint32(logical)}, nil
	}

	// 2. Relative negative duration shorthand e.g. '-5m', '-30s'.
	if strings.HasPrefix(lit, "-") {
		d, err := time.ParseDuration(lit)
		if err != nil || d >= 0 {
			return hlc.Timestamp{}, &tdbsql.SQLStateError{
				Code:    sqlStateInvalidDatetimeFormat,
				Message: fmt.Sprintf("invalid relative AS OF SYSTEM TIME duration %q (must be negative Go duration e.g. '-5m')", lit),
			}
		}
		if now.IsZero() {
			now = time.Now().UTC()
		}
		target := now.UTC().Add(d)
		wall, err := timeToBoundedHLCWall(target, lit)
		if err != nil {
			return hlc.Timestamp{}, err
		}
		return hlc.Timestamp{WallTime: wall}, nil
	}

	// 3. RFC3339 / RFC3339Nano timestamp.
	parsed, err := time.Parse(time.RFC3339Nano, lit)
	if err != nil {
		return hlc.Timestamp{}, &tdbsql.SQLStateError{
			Code:    sqlStateInvalidDatetimeFormat,
			Message: fmt.Sprintf("invalid AS OF SYSTEM TIME %q (expected RFC3339, '<wall_ns>,<logical>', or negative duration like '-5m')", lit),
		}
	}
	wall, err := timeToBoundedHLCWall(parsed, lit)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	return hlc.Timestamp{WallTime: wall}, nil
}

// ParseCloneDatabaseDDL parses:
//   - CLONE DATABASE <src> TO <dst>
//   - CLONE DATABASE <src> TO <dst> AS OF SYSTEM TIME '<ts>'
func ParseCloneDatabaseDDL(ddl string, now time.Time) (*CloneDatabaseDDL, error) {
	cleaned := stripLeadingSQLCommentsAndSpace(ddl)
	cleaned = strings.TrimSpace(strings.TrimSuffix(cleaned, ";"))
	if cleaned == "" {
		return nil, sqlSyntaxErr("empty CLONE DATABASE statement")
	}
	tokens, err := tokenizeLocalityDDL(cleaned)
	if err != nil {
		return nil, err
	}
	if len(tokens) < 5 || !strings.EqualFold(tokens[0], "CLONE") || !strings.EqualFold(tokens[1], "DATABASE") || !strings.EqualFold(tokens[3], "TO") {
		return nil, sqlSyntaxErr("expected CLONE DATABASE <src> TO <dst> [AS OF SYSTEM TIME '<ts>']")
	}
	srcDB, err := parseCloneIdentToken(tokens[2])
	if err != nil {
		return nil, err
	}
	dstDB, err := parseCloneIdentToken(tokens[4])
	if err != nil {
		return nil, err
	}
	if srcDB == dstDB {
		return nil, sqlSyntaxErr(fmt.Sprintf("CLONE DATABASE source and target must differ (%q)", srcDB))
	}

	out := &CloneDatabaseDDL{
		SourceDB: srcDB,
		TargetDB: dstDB,
	}
	rest := tokens[5:]
	if len(rest) == 0 {
		return out, nil
	}
	if len(rest) != 5 ||
		!strings.EqualFold(rest[0], "AS") ||
		!strings.EqualFold(rest[1], "OF") ||
		!strings.EqualFold(rest[2], "SYSTEM") ||
		!strings.EqualFold(rest[3], "TIME") {
		return nil, sqlSyntaxErr("expected optional AS OF SYSTEM TIME '<timestamp>' clause in CLONE DATABASE")
	}
	ts, err := parseCloneSystemTime(rest[4], now)
	if err != nil {
		return nil, err
	}
	out.AsOfHLC = ts
	return out, nil
}

// ExecuteCloneDatabaseDDL parses ddl and executes a zero-copy database branch
// via mgr.CloneDatabaseZeroCopy, mapping controlplane sentinels to PostgreSQL
// SQLSTATE errors while preserving sentinel unwrapping.
func ExecuteCloneDatabaseDDL(ctx context.Context, mgr *controlplane.PITRBranchManager, ddl string, now time.Time) (*controlplane.CloneDatabaseResult, error) {
	parsed, err := ParseCloneDatabaseDDL(ddl, now)
	if err != nil {
		return nil, err
	}
	if mgr == nil {
		return nil, wrapSQLState(pgwire.SQLStateFeatureNotSupported, controlplane.ErrObjStoreRequired.Error(), controlplane.ErrObjStoreRequired)
	}
	res, err := mgr.CloneDatabaseZeroCopy(ctx, controlplane.CloneDatabaseRequest{
		SourceDB: parsed.SourceDB,
		TargetDB: parsed.TargetDB,
		AsOfHLC:  parsed.AsOfHLC,
	})
	if err != nil {
		switch {
		case errors.Is(err, controlplane.ErrObjStoreRequired):
			return nil, wrapSQLState(pgwire.SQLStateFeatureNotSupported, err.Error(), err)
		case errors.Is(err, controlplane.ErrAlreadyExists):
			return nil, wrapSQLState(sqlStateDuplicateDatabase, err.Error(), err)
		case errors.Is(err, controlplane.ErrNotFound):
			return nil, wrapSQLState(sqlStateInvalidCatalogName, err.Error(), err)
		case errors.Is(err, controlplane.ErrInvalidArgument):
			return nil, wrapSQLState(pgwire.SQLStateInvalidParameter, err.Error(), err)
		default:
			return nil, err
		}
	}
	return res, nil
}
