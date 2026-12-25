package node

import (
	"fmt"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

const r2HostSuffix = ".r2.cloudflarestorage.com"

// ParseObjStoreURI parses an opt-in --objstore URI into S3Config:
//   - "" (empty): returns zero S3Config (object store disabled; pure P2P TCP)
//   - s3://<bucket>[/<prefix>][?endpoint=<http(s)://...>&region=<reg>&path_style=true|false&access_key=...&secret_key=...&session_token=...]
//   - r2://<account>.r2.cloudflarestorage.com/<bucket>[/<prefix>][?region=<reg>&...]
//   - r2://<bucket>[/<prefix>]?account=<account>[&region=<reg>&...]
//   - r2://<bucket>[/<prefix>]?endpoint=<http(s)://...>[&region=<reg>&...]
//   - file:///<abs-dir>[?prefix=<prefix>]
//
// Malformed URIs, unsupported schemes, unknown query parameters, userinfo,
// fragments, or path-traversal segments fail closed with
// virtuallog.ErrInvalidConfig.
func ParseObjStoreURI(raw string) (S3Config, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return S3Config{}, nil
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return S3Config{}, fmt.Errorf("%w: parse objstore URI %q: %v", virtuallog.ErrInvalidConfig, raw, err)
	}
	if u.Fragment != "" || strings.Contains(trimmed, "#") {
		return S3Config{}, fmt.Errorf("%w: objstore URI %q must not contain a fragment", virtuallog.ErrInvalidConfig, raw)
	}
	if u.User != nil {
		return S3Config{}, fmt.Errorf("%w: objstore URI %q must not contain userinfo", virtuallog.ErrInvalidConfig, raw)
	}

	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	switch scheme {
	case "s3":
		return parseS3ObjStoreURI(u, raw)
	case "r2":
		return parseR2ObjStoreURI(u, raw)
	case "file":
		return parseFileObjStoreURI(u, raw)
	default:
		return S3Config{}, fmt.Errorf("%w: unsupported objstore URI scheme %q (want s3, r2, or file)", virtuallog.ErrInvalidConfig, u.Scheme)
	}
}

func parseS3ObjStoreURI(u *url.URL, raw string) (S3Config, error) {
	bucket, err := validateBucketName(u.Host)
	if err != nil {
		return S3Config{}, fmt.Errorf("%w: invalid s3 bucket in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
	}
	prefix, err := parseCleanURIPrefix(u.Path)
	if err != nil {
		return S3Config{}, fmt.Errorf("%w: invalid s3 prefix in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
	}

	q := u.Query()
	if err := rejectUnknownQueryParams(q, "endpoint", "region", "path_style", "access_key", "secret_key", "session_token"); err != nil {
		return S3Config{}, fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}

	region := strings.TrimSpace(q.Get("region"))
	endpointRaw := strings.TrimRight(strings.TrimSpace(q.Get("endpoint")), "/")
	pathStyleSet := q.Has("path_style")
	pathStyle := false
	if pathStyleSet {
		b, perr := strconv.ParseBool(strings.TrimSpace(q.Get("path_style")))
		if perr != nil {
			return S3Config{}, fmt.Errorf("%w: invalid path_style %q in %q", virtuallog.ErrInvalidConfig, q.Get("path_style"), raw)
		}
		pathStyle = b
	}

	var endpoint string
	if endpointRaw != "" {
		if err := validateHTTPBaseURL(endpointRaw); err != nil {
			return S3Config{}, fmt.Errorf("%w: invalid s3 endpoint %q: %v", virtuallog.ErrInvalidConfig, endpointRaw, err)
		}
		epURL, _ := url.Parse(endpointRaw)
		if pathStyleSet && !pathStyle {
			if epURL.Path != "" && epURL.Path != "/" {
				return S3Config{}, fmt.Errorf("%w: path_style=false cannot be combined with endpoint path %q", virtuallog.ErrInvalidConfig, endpointRaw)
			}
			endpoint = fmt.Sprintf("%s://%s.%s", epURL.Scheme, bucket, epURL.Host)
		} else {
			endpoint = endpointRaw + "/" + bucket
		}
	} else {
		if region == "" {
			region = "us-east-1"
		}
		if pathStyle {
			endpoint = fmt.Sprintf("https://s3.%s.amazonaws.com/%s", region, bucket)
		} else {
			endpoint = fmt.Sprintf("https://%s.s3.%s.amazonaws.com", bucket, region)
		}
	}
	if err := validateHTTPBaseURL(endpoint); err != nil {
		return S3Config{}, fmt.Errorf("%w: synthesized s3 endpoint %q is invalid: %v", virtuallog.ErrInvalidConfig, endpoint, err)
	}

	return S3Config{
		Endpoint:        endpoint,
		Prefix:          prefix,
		Region:          region,
		Service:         "s3",
		AccessKeyID:     strings.TrimSpace(q.Get("access_key")),
		SecretAccessKey: strings.TrimSpace(q.Get("secret_key")),
		SessionToken:    strings.TrimSpace(q.Get("session_token")),
	}, nil
}

func parseR2ObjStoreURI(u *url.URL, raw string) (S3Config, error) {
	q := u.Query()
	if err := rejectUnknownQueryParams(q, "account", "endpoint", "region", "access_key", "secret_key", "session_token"); err != nil {
		return S3Config{}, fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}

	region := strings.TrimSpace(q.Get("region"))
	if region == "" {
		region = "auto"
	}
	accountQuery := strings.TrimSpace(q.Get("account"))
	endpointQuery := strings.TrimRight(strings.TrimSpace(q.Get("endpoint")), "/")

	hostLower := strings.ToLower(strings.TrimSpace(u.Host))
	var (
		bucket   string
		prefix   string
		endpoint string
	)

	if strings.HasSuffix(hostLower, r2HostSuffix) {
		if accountQuery != "" || endpointQuery != "" {
			return S3Config{}, fmt.Errorf("%w: r2 host URI %q cannot also specify account or endpoint query parameters", virtuallog.ErrInvalidConfig, raw)
		}
		account := strings.TrimSuffix(hostLower, r2HostSuffix)
		if err := validateR2AccountID(account); err != nil {
			return S3Config{}, fmt.Errorf("%w: invalid r2 account in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
		}
		trimmedPath := strings.Trim(u.Path, "/")
		if trimmedPath == "" {
			return S3Config{}, fmt.Errorf("%w: r2 URI %q missing bucket in path", virtuallog.ErrInvalidConfig, raw)
		}
		parts := strings.SplitN(trimmedPath, "/", 2)
		bkt, err := validateBucketName(parts[0])
		if err != nil {
			return S3Config{}, fmt.Errorf("%w: invalid r2 bucket in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
		}
		bucket = bkt
		if len(parts) == 2 {
			p, err := parseCleanURIPrefix(parts[1])
			if err != nil {
				return S3Config{}, fmt.Errorf("%w: invalid r2 prefix in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
			}
			prefix = p
		}
		endpoint = fmt.Sprintf("https://%s/%s", hostLower, bucket)
	} else {
		bkt, err := validateBucketName(u.Host)
		if err != nil {
			return S3Config{}, fmt.Errorf("%w: invalid r2 bucket in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
		}
		bucket = bkt
		p, err := parseCleanURIPrefix(u.Path)
		if err != nil {
			return S3Config{}, fmt.Errorf("%w: invalid r2 prefix in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
		}
		prefix = p
		if (accountQuery == "" && endpointQuery == "") || (accountQuery != "" && endpointQuery != "") {
			return S3Config{}, fmt.Errorf("%w: r2 URI %q requires exactly one of account=... or endpoint=...", virtuallog.ErrInvalidConfig, raw)
		}
		if accountQuery != "" {
			if err := validateR2AccountID(accountQuery); err != nil {
				return S3Config{}, fmt.Errorf("%w: invalid r2 account in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
			}
			endpoint = fmt.Sprintf("https://%s%s/%s", strings.ToLower(accountQuery), r2HostSuffix, bucket)
		} else {
			if err := validateHTTPBaseURL(endpointQuery); err != nil {
				return S3Config{}, fmt.Errorf("%w: invalid r2 endpoint %q: %v", virtuallog.ErrInvalidConfig, endpointQuery, err)
			}
			endpoint = endpointQuery + "/" + bucket
		}
	}

	if err := validateHTTPBaseURL(endpoint); err != nil {
		return S3Config{}, fmt.Errorf("%w: synthesized r2 endpoint %q is invalid: %v", virtuallog.ErrInvalidConfig, endpoint, err)
	}

	return S3Config{
		Endpoint:        endpoint,
		Prefix:          prefix,
		Region:          region,
		Service:         "s3",
		AccessKeyID:     strings.TrimSpace(q.Get("access_key")),
		SecretAccessKey: strings.TrimSpace(q.Get("secret_key")),
		SessionToken:    strings.TrimSpace(q.Get("session_token")),
	}, nil
}

func parseFileObjStoreURI(u *url.URL, raw string) (S3Config, error) {
	if strings.TrimSpace(u.Host) != "" {
		return S3Config{}, fmt.Errorf("%w: file objstore URI %q must not specify a host (use file:///abs/path)", virtuallog.ErrInvalidConfig, raw)
	}
	if strings.TrimSpace(u.Path) == "" || !strings.HasPrefix(u.Path, "/") {
		return S3Config{}, fmt.Errorf("%w: file objstore URI %q requires an absolute directory path", virtuallog.ErrInvalidConfig, raw)
	}
	if err := validateFileURIPath(u.Path); err != nil {
		return S3Config{}, fmt.Errorf("%w: invalid file objstore path in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
	}
	if u.RawPath != "" {
		if err := validateFileURIPath(u.RawPath); err != nil {
			return S3Config{}, fmt.Errorf("%w: invalid file objstore raw path in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
		}
	}
	q := u.Query()
	if err := rejectUnknownQueryParams(q, "prefix"); err != nil {
		return S3Config{}, fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}
	prefix, err := parseCleanURIPrefix(q.Get("prefix"))
	if err != nil {
		return S3Config{}, fmt.Errorf("%w: invalid file objstore prefix in %q: %v", virtuallog.ErrInvalidConfig, raw, err)
	}
	return S3Config{
		FSDir:  filepath.Clean(u.Path),
		Prefix: prefix,
	}, nil
}

func validateFileURIPath(p string) error {
	if !utf8.ValidString(p) {
		return fmt.Errorf("path is not valid UTF-8")
	}
	if strings.Contains(p, "\\") {
		return fmt.Errorf("path %q must not contain backslashes", p)
	}
	for i := 0; i < len(p); i++ {
		if p[i] < 0x20 || p[i] == 0x7f {
			return fmt.Errorf("path contains control characters")
		}
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return fmt.Errorf("path %q must not contain '..' traversal segments", p)
		}
	}
	return nil
}

func validateBucketName(raw string) (string, error) {
	b := strings.TrimSpace(raw)
	if b == "" || b == "." || b == ".." || strings.Contains(b, "..") || !utf8.ValidString(b) || strings.ContainsAny(b, "/\\:@?# \t\r\n") {
		return "", fmt.Errorf("invalid bucket name %q", raw)
	}
	for i := 0; i < len(b); i++ {
		if b[i] < 0x20 || b[i] == 0x7f {
			return "", fmt.Errorf("bucket name contains control characters")
		}
	}
	return b, nil
}

func validateR2AccountID(raw string) error {
	s := strings.TrimSpace(raw)
	if s == "" || !utf8.ValidString(s) || strings.ContainsAny(s, "./\\:@?# \t\r\n") {
		return fmt.Errorf("invalid R2 account ID %q", raw)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return fmt.Errorf("R2 account ID contains control characters")
		}
	}
	return nil
}

func parseCleanURIPrefix(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if strings.Contains(raw, "\\") {
		return "", fmt.Errorf("prefix %q must not contain backslashes", raw)
	}
	trimmed := strings.Trim(raw, "/")
	if trimmed == "" {
		return "", nil
	}
	if !utf8.ValidString(trimmed) {
		return "", fmt.Errorf("prefix is not valid UTF-8")
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("prefix %q contains unsafe segment %q", raw, seg)
		}
		for i := 0; i < len(seg); i++ {
			if seg[i] < 0x20 || seg[i] == 0x7f {
				return "", fmt.Errorf("prefix contains control character")
			}
		}
	}
	return trimmed, nil
}

func rejectUnknownQueryParams(q url.Values, allowed ...string) error {
	allowSet := make(map[string]struct{}, len(allowed))
	for _, k := range allowed {
		allowSet[k] = struct{}{}
	}
	for k := range q {
		if _, ok := allowSet[k]; !ok {
			return fmt.Errorf("unsupported objstore URI query parameter %q", k)
		}
	}
	return nil
}

// ApplyObjStoreURI parses rawURI and merges it into dst while preserving 100%
// backward compatibility with legacy -s3-* flags and rejecting conflicting flag
// combinations fail-closed.
func ApplyObjStoreURI(dst *S3Config, rawURI string, setFlags map[string]bool) error {
	if dst == nil {
		return fmt.Errorf("%w: destination S3Config is nil", virtuallog.ErrInvalidConfig)
	}
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return nil
	}
	if setFlags["s3-endpoint"] {
		return fmt.Errorf("%w: cannot combine -objstore with legacy -s3-endpoint", virtuallog.ErrInvalidConfig)
	}
	if setFlags["s3-fs-dir"] {
		return fmt.Errorf("%w: cannot combine -objstore with legacy -s3-fs-dir", virtuallog.ErrInvalidConfig)
	}

	parsed, err := ParseObjStoreURI(trimmed)
	if err != nil {
		return err
	}
	parsedURL, _ := url.Parse(trimmed)
	q := parsedURL.Query()
	if setFlags["s3-prefix"] && parsed.Prefix != "" && strings.Trim(strings.TrimSpace(dst.Prefix), "/") != parsed.Prefix {
		return fmt.Errorf("%w: conflicting -objstore prefix %q and -s3-prefix %q", virtuallog.ErrInvalidConfig, parsed.Prefix, dst.Prefix)
	}
	if setFlags["s3-region"] && strings.TrimSpace(q.Get("region")) != "" && strings.TrimSpace(dst.Region) != parsed.Region {
		return fmt.Errorf("%w: conflicting -objstore region %q and -s3-region %q", virtuallog.ErrInvalidConfig, parsed.Region, dst.Region)
	}
	if setFlags["s3-access-key"] && parsed.AccessKeyID != "" && strings.TrimSpace(dst.AccessKeyID) != parsed.AccessKeyID {
		return fmt.Errorf("%w: conflicting -objstore access_key and -s3-access-key", virtuallog.ErrInvalidConfig)
	}
	if setFlags["s3-secret-key"] && parsed.SecretAccessKey != "" && strings.TrimSpace(dst.SecretAccessKey) != parsed.SecretAccessKey {
		return fmt.Errorf("%w: conflicting -objstore secret_key and -s3-secret-key", virtuallog.ErrInvalidConfig)
	}
	if setFlags["s3-session-token"] && parsed.SessionToken != "" && strings.TrimSpace(dst.SessionToken) != parsed.SessionToken {
		return fmt.Errorf("%w: conflicting -objstore session_token and -s3-session-token", virtuallog.ErrInvalidConfig)
	}

	dst.Endpoint = parsed.Endpoint
	dst.FSDir = parsed.FSDir
	if parsed.Prefix != "" {
		dst.Prefix = parsed.Prefix
	}
	if parsed.Service != "" {
		dst.Service = parsed.Service
	}
	if parsed.Region != "" && !setFlags["s3-region"] {
		dst.Region = parsed.Region
	}
	if parsed.AccessKeyID != "" && !setFlags["s3-access-key"] {
		dst.AccessKeyID = parsed.AccessKeyID
	}
	if parsed.SecretAccessKey != "" && !setFlags["s3-secret-key"] {
		dst.SecretAccessKey = parsed.SecretAccessKey
	}
	if parsed.SessionToken != "" && !setFlags["s3-session-token"] {
		dst.SessionToken = parsed.SessionToken
	}
	return nil
}

// BuildObjStoreBackendFromURI parses rawURI and constructs the corresponding
// objstore.Backend (returning nil, nil when rawURI is empty).
func BuildObjStoreBackendFromURI(rawURI string) (objstore.Backend, S3Config, error) {
	cfg, err := ParseObjStoreURI(rawURI)
	if err != nil {
		return nil, S3Config{}, err
	}
	if cfg.Endpoint == "" && cfg.FSDir == "" {
		return nil, cfg, nil
	}
	b, err := buildObjstoreBackend(cfg)
	if err != nil {
		return nil, S3Config{}, err
	}
	return b, cfg, nil
}
