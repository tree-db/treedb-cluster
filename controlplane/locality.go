package controlplane

import (
	"fmt"
	"strings"
)

// LocalityTier represents a single ordered key=value tier in a node's
// hierarchical failure-domain locality (e.g. region=us-east, zone=us-east-1a).
type LocalityTier struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Locality is an ordered sequence of hierarchical failure-domain tiers from
// coarsest to finest (e.g. region -> zone -> rack).
type Locality []LocalityTier

// ParseLocality parses a comma-separated hierarchical locality string such as
// "region=us-east,zone=us-east-1a". Fails closed with ErrInvalidArgument on
// empty strings, whitespace/control chars, malformed segments, or duplicate keys.
func ParseLocality(raw string) (Locality, error) {
	if raw == "" {
		return nil, fmt.Errorf("%w: locality string is empty", ErrInvalidArgument)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] <= 0x20 || raw[i] == 0x7f {
			return nil, fmt.Errorf("%w: locality %q contains whitespace or control character", ErrInvalidArgument, raw)
		}
	}
	parts := strings.Split(raw, ",")
	out := make(Locality, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, seg := range parts {
		eq := strings.IndexByte(seg, '=')
		if eq <= 0 || eq == len(seg)-1 {
			return nil, fmt.Errorf("%w: malformed locality segment %q", ErrInvalidArgument, seg)
		}
		k, v := seg[:eq], seg[eq+1:]
		if err := validateLocalityToken("locality key", k); err != nil {
			return nil, err
		}
		if err := validateLocalityToken("locality value", v); err != nil {
			return nil, err
		}
		kl := strings.ToLower(k)
		if _, dup := seen[kl]; dup {
			return nil, fmt.Errorf("%w: duplicate locality key %q", ErrInvalidArgument, k)
		}
		seen[kl] = struct{}{}
		out = append(out, LocalityTier{Key: k, Value: v})
	}
	return out, nil
}

// Validate checks every tier token and rejects duplicate keys. Empty Locality
// is valid for 100% backward compatibility with legacy NodeInfo.AZ configs.
func (l Locality) Validate() error {
	if len(l) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(l))
	for _, t := range l {
		if err := validateLocalityToken("locality key", t.Key); err != nil {
			return err
		}
		if err := validateLocalityToken("locality value", t.Value); err != nil {
			return err
		}
		kl := strings.ToLower(t.Key)
		if _, dup := seen[kl]; dup {
			return fmt.Errorf("%w: duplicate locality key %q", ErrInvalidArgument, t.Key)
		}
		seen[kl] = struct{}{}
	}
	return nil
}

func validateLocalityToken(kind, tok string) error {
	if tok == "" {
		return fmt.Errorf("%w: empty %s", ErrInvalidArgument, kind)
	}
	for i := 0; i < len(tok); i++ {
		c := tok[i]
		alnum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if (i == 0 && !alnum) || (!alnum && c != '.' && c != '_' && c != '-') {
			return fmt.Errorf("%w: invalid %s %q", ErrInvalidArgument, kind, tok)
		}
	}
	return nil
}

// String renders l as canonical "k1=v1,k2=v2" form.
func (l Locality) String() string {
	if len(l) == 0 {
		return ""
	}
	var b strings.Builder
	for i, t := range l {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(t.Key)
		b.WriteByte('=')
		b.WriteString(t.Value)
	}
	return b.String()
}

// Clone returns a deep copy of l.
func (l Locality) Clone() Locality {
	if len(l) == 0 {
		return nil
	}
	cp := make(Locality, len(l))
	copy(cp, l)
	return cp
}

// IsEmpty reports whether l has zero tiers.
func (l Locality) IsEmpty() bool { return len(l) == 0 }

// Value returns the tier value matching key (case-insensitive on key).
func (l Locality) Value(key string) (string, bool) {
	for _, t := range l {
		if strings.EqualFold(t.Key, key) {
			return t.Value, true
		}
	}
	return "", false
}

// Region returns the "region" tier value, or "" if absent.
func (l Locality) Region() string { v, _ := l.Value("region"); return v }

// Zone returns the "zone" tier value, or "" if absent.
func (l Locality) Zone() string { v, _ := l.Value("zone"); return v }

// Equal reports whether l and other have identical ordered tiers.
func (l Locality) Equal(other Locality) bool {
	if len(l) != len(other) {
		return false
	}
	for i := range l {
		if l[i] != other[i] {
			return false
		}
	}
	return true
}

// Matches reports whether l satisfies every tier constraint in filter.
func (l Locality) Matches(filter Locality) bool {
	for _, req := range filter {
		if got, ok := l.Value(req.Key); !ok || got != req.Value {
			return false
		}
	}
	return true
}

// CommonPrefixLen returns the number of leading hierarchical tiers shared by a and b.
func CommonPrefixLen(a, b Locality) int {
	n := minInt(len(a), len(b))
	common := 0
	for i := 0; i < n; i++ {
		if !strings.EqualFold(a[i].Key, b[i].Key) || a[i].Value != b[i].Value {
			break
		}
		common++
	}
	return common
}

// DiversityScore returns failure-domain diversity in [0.0, 1.0]: 1.0 for
// disjoint top-level domains (regions), 0.5 for same-region distinct-zone, 0.0 for identical.
func DiversityScore(a, b Locality) float64 {
	maxLen := max(len(a), len(b))
	if maxLen == 0 {
		return 0.0
	}
	return 1.0 - float64(CommonPrefixLen(a, b))/float64(maxLen)
}

// LocalitySetDiversity returns the minimum DiversityScore between target and existing.
func LocalitySetDiversity(target Locality, existing []Locality) float64 {
	if len(existing) == 0 {
		return 1.0
	}
	minScore := 1.0
	for _, ex := range existing {
		if sc := DiversityScore(target, ex); sc < minScore {
			minScore = sc
		}
	}
	return minScore
}

// EffectiveLocality normalizes legacy NodeInfo.AZ seamlessly to
// Locality{{Key: "zone", Value: n.AZ}} when n.Locality is empty.
func (n *NodeInfo) EffectiveLocality() Locality {
	if n == nil {
		return nil
	}
	if len(n.Locality) > 0 {
		out := n.Locality.Clone()
		if out.Zone() == "" && n.AZ != "" {
			out = append(out, LocalityTier{Key: "zone", Value: n.AZ})
		}
		return out
	}
	if n.AZ != "" {
		return Locality{{Key: "zone", Value: n.AZ}}
	}
	return nil
}

// EffectiveAZ returns Locality.Zone() when present, falling back to legacy n.AZ.
func (n *NodeInfo) EffectiveAZ() string {
	if n == nil {
		return ""
	}
	if z := n.Locality.Zone(); z != "" {
		return z
	}
	return n.AZ
}

// EffectiveRegion returns n's region tier value, or "" for zone-only legacy nodes.
func (n *NodeInfo) EffectiveRegion() string {
	if n == nil {
		return ""
	}
	return n.Locality.Region()
}

// NormalizeNodeLocality returns n.EffectiveLocality().
func NormalizeNodeLocality(n *NodeInfo) Locality { return n.EffectiveLocality() }
