package distexec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"unicode/utf8"
)

// collectReferencedFields gathers every top-level document field name referenced
// by WHERE, GROUP BY, aggregates, projections, or ORDER BY, mapping each name
// to itself for O(1) canonical key lookup. Returns (nil, false) when full
// document decoding is required (e.g., SELECT * without aggregates).
func collectReferencedFields(where *Predicate, groupBy []string, aggs []AggregateSpec, projections []string, orderBy []OrderBySpec) (map[string]string, bool) {
	isAgg := len(aggs) > 0 || len(groupBy) > 0
	if !isAgg && len(projections) == 0 {
		return nil, false
	}
	fields := make(map[string]string, len(groupBy)+len(aggs)+len(projections)+len(orderBy)+4)
	collectPredicateFields(where, fields)
	for _, g := range groupBy {
		fields[g] = g
	}
	for _, a := range aggs {
		if a.Op == AggCount && (a.Field == "" || a.Field == "*") {
			continue
		}
		fields[a.Field] = a.Field
	}
	for _, p := range projections {
		fields[p] = p
	}
	for _, ob := range orderBy {
		fields[ob.Field] = ob.Field
	}
	return fields, true
}

func collectPredicateFields(p *Predicate, out map[string]string) {
	if p == nil {
		return
	}
	switch p.Op {
	case OpAnd, OpOr, OpNot:
		for i := range p.Children {
			collectPredicateFields(&p.Children[i], out)
		}
	default:
		out[p.Field] = p.Field
	}
}

var errFastJSONFallback = errors.New("fast json fallback")

// decodeNeededJSONFields extracts only keys in `needed` from a top-level JSON
// object into `dst` (which is cleared and reused across rows) without reflection
// or per-row map allocations, while strictly validating JSON syntax.
// If a needed key/value uses escapes or nested containers, it falls back cleanly
// to encoding/json.Unmarshal so semantics remain 100% identical.
func decodeNeededJSONFields(raw []byte, needed map[string]string, dst map[string]any) error {
	clear(dst)
	if err := scanFlatJSONObject(raw, needed, dst); err != nil {
		if errors.Is(err, errFastJSONFallback) {
			clear(dst)
			var full map[string]any
			if uerr := json.Unmarshal(raw, &full); uerr != nil {
				return uerr
			}
			for k := range needed {
				if v, ok := full[k]; ok {
					dst[k] = v
				}
			}
			return nil
		}
		return err
	}
	return nil
}

func skipJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func scanFlatJSONObject(b []byte, needed map[string]string, dst map[string]any) error {
	n := len(b)
	i := skipJSONWS(b, 0)
	if i >= n || b[i] != '{' {
		return errFastJSONFallback
	}
	i = skipJSONWS(b, i+1)
	if i < n && b[i] == '}' {
		i = skipJSONWS(b, i+1)
		if i != n {
			return errFastJSONFallback
		}
		return nil
	}
	for {
		if i >= n || b[i] != '"' {
			return errFastJSONFallback
		}
		kStart := i + 1
		kEnd, escaped, ok := scanJSONStringEnd(b, kStart)
		if !ok {
			return errFastJSONFallback
		}
		if escaped {
			return errFastJSONFallback
		}
		keyBytes := b[kStart:kEnd]
		i = skipJSONWS(b, kEnd+1)
		if i >= n || b[i] != ':' {
			return errFastJSONFallback
		}
		i = skipJSONWS(b, i+1)
		if i >= n {
			return errFastJSONFallback
		}

		// Zero-allocation O(1) map lookup returning the pre-interned canonical key.
		canonKey, want := needed[string(keyBytes)]
		if want {
			val, next, err := parseFastJSONValue(b, i)
			if err != nil {
				return err
			}
			dst[canonKey] = val
			i = next
		} else {
			next, err := skipFastJSONValue(b, i, 0)
			if err != nil {
				return err
			}
			i = next
		}

		i = skipJSONWS(b, i)
		if i >= n {
			return errFastJSONFallback
		}
		if b[i] == ',' {
			i = skipJSONWS(b, i+1)
			continue
		}
		if b[i] == '}' {
			i = skipJSONWS(b, i+1)
			if i != n {
				return errFastJSONFallback
			}
			return nil
		}
		return errFastJSONFallback
	}
}

func scanJSONStringEnd(b []byte, start int) (end int, escaped bool, ok bool) {
	nonASCII := false
	for i := start; i < len(b); i++ {
		c := b[i]
		if c == '"' {
			if nonASCII && !utf8.Valid(b[start:i]) {
				return 0, true, false
			}
			return i, escaped, true
		}
		if c == '\\' {
			escaped = true
			i++
			if i >= len(b) {
				return 0, true, false
			}
			continue
		}
		if c < 0x20 {
			return 0, escaped, false
		}
		if c >= 0x80 {
			nonASCII = true
		}
	}
	return 0, escaped, false
}

func parseFastJSONValue(b []byte, i int) (any, int, error) {
	if i >= len(b) {
		return nil, 0, errFastJSONFallback
	}
	switch b[i] {
	case '"':
		end, escaped, ok := scanJSONStringEnd(b, i+1)
		if !ok || escaped {
			return nil, 0, errFastJSONFallback
		}
		return string(b[i+1 : end]), end + 1, nil
	case 't':
		if i+4 <= len(b) && b[i+1] == 'r' && b[i+2] == 'u' && b[i+3] == 'e' {
			return true, i + 4, nil
		}
		return nil, 0, errFastJSONFallback
	case 'f':
		if i+5 <= len(b) && b[i+1] == 'a' && b[i+2] == 'l' && b[i+3] == 's' && b[i+4] == 'e' {
			return false, i + 5, nil
		}
		return nil, 0, errFastJSONFallback
	case 'n':
		if i+4 <= len(b) && b[i+1] == 'u' && b[i+2] == 'l' && b[i+3] == 'l' {
			return nil, i + 4, nil
		}
		return nil, 0, errFastJSONFallback
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		end, _, ok := scanJSONNumberEnd(b, i)
		if !ok {
			return nil, 0, errFastJSONFallback
		}
		f, err := strconv.ParseFloat(string(b[i:end]), 64)
		if err != nil {
			return nil, 0, errFastJSONFallback
		}
		return f, end, nil
	default:
		// Nested objects/arrays on a needed field fall back cleanly to json.Unmarshal.
		return nil, 0, errFastJSONFallback
	}
}

func scanJSONNumberEnd(b []byte, start int) (end int, hasExp bool, ok bool) {
	n := len(b)
	i := start
	if i < n && b[i] == '-' {
		i++
	}
	if i >= n {
		return 0, false, false
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return 0, false, false
	}
	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return 0, false, false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		hasExp = true
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return 0, true, false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i, hasExp, true
}

func isHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// skipJSONString validates and skips an unreferenced RFC-8259 JSON string
// starting at the byte immediately after the opening quote, returning the index
// immediately after the closing quote. Valid escapes (\n, \", \uXXXX, etc.) and
// non-ASCII bytes are skipped without triggering a full-row json.Unmarshal.
func skipJSONString(b []byte, start int) (int, bool) {
	for i := start; i < len(b); i++ {
		c := b[i]
		if c == '"' {
			return i + 1, true
		}
		if c == '\\' {
			i++
			if i >= len(b) {
				return 0, false
			}
			switch b[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			case 'u':
				if i+4 >= len(b) || !isHexDigit(b[i+1]) || !isHexDigit(b[i+2]) || !isHexDigit(b[i+3]) || !isHexDigit(b[i+4]) {
					return 0, false
				}
				i += 4
			default:
				return 0, false
			}
			continue
		}
		if c < 0x20 {
			return 0, false
		}
	}
	return 0, false
}

func skipFastJSONValue(b []byte, i int, depth int) (int, error) {
	if depth > 64 || i >= len(b) {
		return 0, errFastJSONFallback
	}
	switch b[i] {
	case '"':
		next, ok := skipJSONString(b, i+1)
		if !ok {
			return 0, errFastJSONFallback
		}
		return next, nil
	case 't':
		if i+4 <= len(b) && b[i+1] == 'r' && b[i+2] == 'u' && b[i+3] == 'e' {
			return i + 4, nil
		}
		return 0, errFastJSONFallback
	case 'f':
		if i+5 <= len(b) && b[i+1] == 'a' && b[i+2] == 'l' && b[i+3] == 's' && b[i+4] == 'e' {
			return i + 5, nil
		}
		return 0, errFastJSONFallback
	case 'n':
		if i+4 <= len(b) && b[i+1] == 'u' && b[i+2] == 'l' && b[i+3] == 'l' {
			return i + 4, nil
		}
		return 0, errFastJSONFallback
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		end, hasExp, ok := scanJSONNumberEnd(b, i)
		if !ok {
			return 0, errFastJSONFallback
		}
		// Match encoding/json float64 overflow/underflow checks on large or
		// exponent-bearing skipped numbers without paying ParseFloat on ordinary
		// short integers/decimals.
		if hasExp || end-i > 15 {
			if _, err := strconv.ParseFloat(string(b[i:end]), 64); err != nil {
				return 0, errFastJSONFallback
			}
		}
		return end, nil
	case '[':
		i = skipJSONWS(b, i+1)
		if i < len(b) && b[i] == ']' {
			return i + 1, nil
		}
		for {
			next, err := skipFastJSONValue(b, i, depth+1)
			if err != nil {
				return 0, err
			}
			i = skipJSONWS(b, next)
			if i >= len(b) {
				return 0, errFastJSONFallback
			}
			if b[i] == ',' {
				i = skipJSONWS(b, i+1)
				continue
			}
			if b[i] == ']' {
				return i + 1, nil
			}
			return 0, errFastJSONFallback
		}
	case '{':
		i = skipJSONWS(b, i+1)
		if i < len(b) && b[i] == '}' {
			return i + 1, nil
		}
		for {
			if i >= len(b) || b[i] != '"' {
				return 0, errFastJSONFallback
			}
			afterKey, ok := skipJSONString(b, i+1)
			if !ok {
				return 0, errFastJSONFallback
			}
			i = skipJSONWS(b, afterKey)
			if i >= len(b) || b[i] != ':' {
				return 0, errFastJSONFallback
			}
			next, err := skipFastJSONValue(b, skipJSONWS(b, i+1), depth+1)
			if err != nil {
				return 0, err
			}
			i = skipJSONWS(b, next)
			if i >= len(b) {
				return 0, errFastJSONFallback
			}
			if b[i] == ',' {
				i = skipJSONWS(b, i+1)
				continue
			}
			if b[i] == '}' {
				return i + 1, nil
			}
			return 0, errFastJSONFallback
		}
	default:
		return 0, errFastJSONFallback
	}
}

// appendGroupKeyBytes formats the canonical group key for cols from doc into dst
// without fmt.Sprintf/strings.Builder allocations for common JSON scalar types,
// remaining byte-identical to buildGroupKey.
func appendGroupKeyBytes(dst []byte, tmp []byte, cols []string, doc map[string]any) ([]byte, []byte) {
	dst = dst[:0]
	for _, c := range cols {
		v := doc[c]
		tmp = tmp[:0]
		switch tv := v.(type) {
		case nil:
			tmp = append(tmp, "<nil>:<nil>"...)
		case string:
			tmp = append(tmp, "string:"...)
			tmp = append(tmp, tv...)
		case float64:
			tmp = append(tmp, "float64:"...)
			tmp = strconv.AppendFloat(tmp, tv, 'g', -1, 64)
		case bool:
			if tv {
				tmp = append(tmp, "bool:true"...)
			} else {
				tmp = append(tmp, "bool:false"...)
			}
		case int:
			tmp = append(tmp, "int:"...)
			tmp = strconv.AppendInt(tmp, int64(tv), 10)
		case int64:
			tmp = append(tmp, "int64:"...)
			tmp = strconv.AppendInt(tmp, tv, 10)
		default:
			var buf bytes.Buffer
			fmt.Fprintf(&buf, "%T:%v", v, v)
			tmp = append(tmp, buf.Bytes()...)
		}
		dst = strconv.AppendInt(dst, int64(len(tmp)), 10)
		dst = append(dst, ':')
		dst = append(dst, tmp...)
		dst = append(dst, ';')
	}
	return dst, tmp
}
