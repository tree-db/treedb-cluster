package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/dr"
	"github.com/tree-db/treedb-distributed/hlc"
)

type drRecoverReceipt struct {
	DryRun               bool                   `json:"dry_run"`
	ClusterID            string                 `json:"cluster_id,omitempty"`
	Region               string                 `json:"region,omitempty"`
	TSafe                hlc.Timestamp          `json:"t_safe"`
	TSafeString          string                 `json:"t_safe_string"`
	LimitingRangeID      string                 `json:"limiting_range_id"`
	FencedGeneration     uint64                 `json:"fenced_generation"`
	DRGeneration         uint64                 `json:"dr_generation"`
	ConsensusEpoch       uint64                 `json:"consensus_epoch"`
	RecoveredRanges      int                    `json:"recovered_ranges"`
	WALSegmentsReplayed  int                    `json:"wal_segments_replayed"`
	IntentsRolledForward int                    `json:"intents_rolled_forward"`
	IntentsStripped      int                    `json:"intents_stripped"`
	RTO                  string                 `json:"rto"`
	RTOMs                float64                `json:"rto_ms"`
	FailoverStats        objstore.FailoverStats `json:"failover_stats"`
}

type drS3Creds struct {
	Region          string `json:"region,omitempty"`
	AccessKeyID     string `json:"access_key_id,omitempty"`
	SecretAccessKey string `json:"secret_access_key,omitempty"`
}

func (c drS3Creds) hasSecrets() bool {
	return strings.TrimSpace(c.AccessKeyID) != "" || strings.TrimSpace(c.SecretAccessKey) != ""
}

type drRecoverFileConfig struct {
	ObjStore         string    `json:"objstore,omitempty"`
	ObjStoreDRMirror string    `json:"objstore_dr_mirror,omitempty"`
	Prefix           string    `json:"prefix,omitempty"`
	RestoreDir       string    `json:"restore_dir,omitempty"`
	Region           string    `json:"region,omitempty"`
	DryRun           *bool     `json:"dry_run,omitempty"`
	PrimaryTimeout   string    `json:"primary_timeout,omitempty"`
	Concurrency      int       `json:"concurrency,omitempty"`
	S3               drS3Creds `json:"s3,omitempty"`
	DRS3             drS3Creds `json:"dr_s3,omitempty"`
}

// rawJSONContainsSecrets walks the raw JSON token stream so duplicate keys
// (e.g. {"dr_s3":{"secret_access_key":"real","secret_access_key":""}}) cannot
// overwrite and hide a plaintext credential from the Unix 0600 guard.
func rawJSONContainsSecrets(raw []byte) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	var walk func() bool
	walk = func() bool {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		delim, ok := tok.(json.Delim)
		if !ok {
			return false
		}
		switch delim {
		case '{':
			for dec.More() {
				kTok, kErr := dec.Token()
				if kErr != nil {
					return false
				}
				key, _ := kTok.(string)
				if strings.EqualFold(key, "access_key_id") || strings.EqualFold(key, "secret_access_key") {
					vTok, vErr := dec.Token()
					if vErr != nil {
						return false
					}
					if s, ok := vTok.(string); ok && strings.TrimSpace(s) != "" {
						return true
					}
					continue
				}
				if walk() {
					return true
				}
			}
			_, _ = dec.Token() // closing '}'
		case '[':
			for dec.More() {
				if walk() {
					return true
				}
			}
			_, _ = dec.Token() // closing ']'
		}
		return false
	}
	return walk()
}

func loadDRRecoverFileConfig(path string) (drRecoverFileConfig, time.Duration, error) {
	f, err := openDRConfigFile(path)
	if err != nil {
		return drRecoverFileConfig{}, 0, fmt.Errorf("%w: open -config %q: %v", dr.ErrInvalidConfig, path, err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return drRecoverFileConfig{}, 0, fmt.Errorf("%w: stat -config %q: %v", dr.ErrInvalidConfig, path, err)
	}
	if !info.Mode().IsRegular() {
		return drRecoverFileConfig{}, 0, fmt.Errorf("%w: -config %q must be a regular file", dr.ErrInvalidConfig, path)
	}

	const maxConfigBytes = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(f, maxConfigBytes+1))
	if err != nil {
		return drRecoverFileConfig{}, 0, fmt.Errorf("%w: read -config %q: %v", dr.ErrInvalidConfig, path, err)
	}
	if len(raw) > maxConfigBytes {
		return drRecoverFileConfig{}, 0, fmt.Errorf("%w: -config %q exceeds %d-byte limit", dr.ErrInvalidConfig, path, maxConfigBytes)
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return drRecoverFileConfig{}, 0, fmt.Errorf("%w: -config %q must be a JSON object", dr.ErrInvalidConfig, path)
	}

	var cfg drRecoverFileConfig
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return drRecoverFileConfig{}, 0, fmt.Errorf("%w: decode -config %q: %v", dr.ErrInvalidConfig, path, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return drRecoverFileConfig{}, 0, fmt.Errorf("%w: trailing content in -config %q", dr.ErrInvalidConfig, path)
	}

	if runtime.GOOS != "windows" && (cfg.S3.hasSecrets() || cfg.DRS3.hasSecrets() || rawJSONContainsSecrets(raw)) {
		if info.Mode().Perm()&0o077 != 0 {
			return drRecoverFileConfig{}, 0, fmt.Errorf("%w: -config %q contains S3/R2 credentials with insecure permissions %#o (require 0600)", dr.ErrInvalidConfig, path, info.Mode().Perm())
		}
	}

	var parsedTimeout time.Duration
	if raw := strings.TrimSpace(cfg.PrimaryTimeout); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			return drRecoverFileConfig{}, 0, fmt.Errorf("%w: invalid primary_timeout %q in -config (want positive Go duration such as \"2s\")", dr.ErrInvalidConfig, cfg.PrimaryTimeout)
		}
		parsedTimeout = d
	}
	if cfg.Concurrency < 0 {
		return drRecoverFileConfig{}, 0, fmt.Errorf("%w: negative concurrency %d in -config", dr.ErrInvalidConfig, cfg.Concurrency)
	}
	return cfg, parsedTimeout, nil
}

func isR2URI(rawURI string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURI))
	return err == nil && strings.EqualFold(u.Scheme, "r2")
}

// resolveDRCreds merges credentials with precedence:
// explicit CLI flag > TREEDB_* environment variable > -config JSON file >
// R2_* fallback (r2:// URIs) > default.
// Region resolves independently, while (AccessKeyID, SecretAccessKey) resolves
// strictly as a pair from the highest-precedence source that supplies either
// half so partial rotation never mixes a new key ID with a stale secret.
func resolveDRCreds(uri string, isDR bool, fromCfg, fromFlag drS3Creds, setFlags map[string]bool) drS3Creds {
	out := drS3Creds{
		Region: strings.TrimSpace(fromCfg.Region),
	}

	var envRegion, envAK, envSK string
	var flagRegion, flagAK, flagSK string
	if isDR {
		envRegion, envAK, envSK = "TREEDB_DR_S3_REGION", "TREEDB_DR_S3_ACCESS_KEY", "TREEDB_DR_S3_SECRET_KEY"
		flagRegion, flagAK, flagSK = "dr-s3-region", "dr-s3-access-key", "dr-s3-secret-key"
	} else {
		envRegion, envAK, envSK = "TREEDB_S3_REGION", "TREEDB_S3_ACCESS_KEY", "TREEDB_S3_SECRET_KEY"
		flagRegion, flagAK, flagSK = "s3-region", "s3-access-key", "s3-secret-key"
	}

	if v := strings.TrimSpace(os.Getenv(envRegion)); v != "" {
		out.Region = v
	}
	if setFlags[flagRegion] {
		out.Region = strings.TrimSpace(fromFlag.Region)
	}

	envAKVal := strings.TrimSpace(os.Getenv(envAK))
	envSKVal := strings.TrimSpace(os.Getenv(envSK))
	cfgAKVal := strings.TrimSpace(fromCfg.AccessKeyID)
	cfgSKVal := strings.TrimSpace(fromCfg.SecretAccessKey)

	switch {
	case setFlags[flagAK] || setFlags[flagSK]:
		if setFlags[flagAK] {
			out.AccessKeyID = strings.TrimSpace(fromFlag.AccessKeyID)
		}
		if setFlags[flagSK] {
			out.SecretAccessKey = strings.TrimSpace(fromFlag.SecretAccessKey)
		}
	case envAKVal != "" || envSKVal != "":
		out.AccessKeyID = envAKVal
		out.SecretAccessKey = envSKVal
	case cfgAKVal != "" || cfgSKVal != "":
		out.AccessKeyID = cfgAKVal
		out.SecretAccessKey = cfgSKVal
	case isR2URI(uri):
		out.AccessKeyID = strings.TrimSpace(os.Getenv("R2_ACCESS_KEY_ID"))
		out.SecretAccessKey = strings.TrimSpace(os.Getenv("R2_SECRET_ACCESS_KEY"))
	}
	return out
}

func runDRRecover(args []string, out io.Writer) error {
	return runDRRecoverWithIO(args, out, os.Stderr)
}

func runDRRecoverWithIO(args []string, out, errOut io.Writer) error {
	fs := flag.NewFlagSet("treedb-controlplane dr-recover", flag.ContinueOnError)
	if out == nil {
		out = os.Stdout
	}
	if errOut == nil {
		errOut = os.Stderr
	}
	fs.SetOutput(io.Discard)
	var (
		configPath     = fs.String("config", "", "path to optional JSON config file (must be 0600 when containing S3/R2 secrets)")
		primaryURI     = fs.String("objstore", "", "optional primary object-store URI (file://..., http(s)://..., s3://..., r2://...)")
		drMirrorURI    = fs.String("objstore-dr-mirror", "", "DR mirror object-store URI (required; file://..., http(s)://..., s3://..., r2://...)")
		prefix         = fs.String("prefix", "", "object-store prefix (optional)")
		objPrefixAlias = fs.String("objstore-prefix", "", "alias for --prefix")
		restoreDir     = fs.String("restore-dir", "", "local directory for materialized recovered ranges (required unless --dry-run)")
		region         = fs.String("region", "", "surviving DR region identifier (e.g. eu-central)")
		dryRun         = fs.Bool("dry-run", false, "compute consistent T_safe frontier without fencing or mutating DR bucket")
		primaryTimeout = fs.Duration("primary-timeout", 2*time.Second, "per-read timeout for primary FailoverBackend probe before DR fallback")
		concurrency    = fs.Int("concurrency", 16, "parallel range recovery concurrency")
		s3Region       = fs.String("s3-region", "", "AWS S3 region for --objstore")
		s3AccessKey    = fs.String("s3-access-key", "", "DEPRECATED (use -config or TREEDB_S3_ACCESS_KEY): AWS S3 access key ID for --objstore")
		s3SecretKey    = fs.String("s3-secret-key", "", "DEPRECATED (use -config or TREEDB_S3_SECRET_KEY): AWS S3 secret access key for --objstore")
		drS3Region     = fs.String("dr-s3-region", "", "AWS S3 / R2 region for --objstore-dr-mirror")
		drS3AccessKey  = fs.String("dr-s3-access-key", "", "DEPRECATED (use -config or TREEDB_DR_S3_ACCESS_KEY): AWS S3 / R2 access key ID for --objstore-dr-mirror")
		drS3SecretKey  = fs.String("dr-s3-secret-key", "", "DEPRECATED (use -config or TREEDB_DR_S3_SECRET_KEY): AWS S3 / R2 secret access key for --objstore-dr-mirror")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("%w: unexpected positional arguments: %v", dr.ErrInvalidConfig, fs.Args())
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		setFlags[f.Name] = true
	})

	if setFlags["s3-access-key"] || setFlags["s3-secret-key"] || setFlags["dr-s3-access-key"] || setFlags["dr-s3-secret-key"] {
		_, _ = fmt.Fprintln(errOut, "WARNING: passing S3/R2 credentials via CLI flags is deprecated (CWE-214 process-listing exposure); prefer -config (chmod 0600) or TREEDB_S3_*/TREEDB_DR_S3_*/R2_* environment variables")
	}

	var (
		fileCfg    drRecoverFileConfig
		cfgTimeout time.Duration
		err        error
	)
	if strings.TrimSpace(*configPath) != "" {
		fileCfg, cfgTimeout, err = loadDRRecoverFileConfig(strings.TrimSpace(*configPath))
		if err != nil {
			return err
		}
	}

	effPrimaryURI := strings.TrimSpace(fileCfg.ObjStore)
	if setFlags["objstore"] {
		effPrimaryURI = strings.TrimSpace(*primaryURI)
	}
	effDRMirrorURI := strings.TrimSpace(fileCfg.ObjStoreDRMirror)
	if setFlags["objstore-dr-mirror"] {
		effDRMirrorURI = strings.TrimSpace(*drMirrorURI)
	}
	if effDRMirrorURI == "" {
		return dr.ErrObjStoreRequired
	}

	normPrefix := func(p string) string {
		return strings.Trim(strings.ReplaceAll(strings.TrimSpace(p), "\\", "/"), "/")
	}
	pFlag := normPrefix(*prefix)
	pAlias := normPrefix(*objPrefixAlias)
	if pFlag != "" && pAlias != "" && pFlag != pAlias {
		return fmt.Errorf("%w: conflicting --prefix %q and --objstore-prefix %q", dr.ErrInvalidConfig, *prefix, *objPrefixAlias)
	}
	effPrefix := normPrefix(fileCfg.Prefix)
	switch {
	case pFlag != "":
		effPrefix = pFlag
	case pAlias != "":
		effPrefix = pAlias
	case setFlags["prefix"] || setFlags["objstore-prefix"]:
		effPrefix = ""
	}

	effRestoreDir := strings.TrimSpace(fileCfg.RestoreDir)
	if setFlags["restore-dir"] {
		effRestoreDir = strings.TrimSpace(*restoreDir)
	}
	effRegion := strings.TrimSpace(fileCfg.Region)
	if setFlags["region"] {
		effRegion = strings.TrimSpace(*region)
	}
	effDryRun := false
	if fileCfg.DryRun != nil {
		effDryRun = *fileCfg.DryRun
	}
	if setFlags["dry-run"] {
		effDryRun = *dryRun
	}
	effPrimaryTimeout := *primaryTimeout
	if !setFlags["primary-timeout"] && cfgTimeout > 0 {
		effPrimaryTimeout = cfgTimeout
	}
	effConcurrency := *concurrency
	if !setFlags["concurrency"] && fileCfg.Concurrency > 0 {
		effConcurrency = fileCfg.Concurrency
	}

	drCreds := resolveDRCreds(effDRMirrorURI, true, fileCfg.DRS3, drS3Creds{
		Region:          *drS3Region,
		AccessKeyID:     *drS3AccessKey,
		SecretAccessKey: *drS3SecretKey,
	}, setFlags)
	drBackend, drDerivedPrefix, err := openObjStoreURI(effDRMirrorURI, drCreds.Region, drCreds.AccessKeyID, drCreds.SecretAccessKey)
	if err != nil {
		return fmt.Errorf("open --objstore-dr-mirror: %w", err)
	}
	drDerivedNorm := normPrefix(drDerivedPrefix)
	if effPrefix != "" && drDerivedNorm != "" && effPrefix != drDerivedNorm {
		return fmt.Errorf("%w: conflicting --prefix %q and DR URI prefix %q", dr.ErrInvalidConfig, effPrefix, drDerivedPrefix)
	}
	if effPrefix == "" {
		effPrefix = drDerivedNorm
	}

	var primaryBackend objstore.Backend
	if effPrimaryURI != "" {
		priCreds := resolveDRCreds(effPrimaryURI, false, fileCfg.S3, drS3Creds{
			Region:          *s3Region,
			AccessKeyID:     *s3AccessKey,
			SecretAccessKey: *s3SecretKey,
		}, setFlags)
		primaryBackend, _, err = openObjStoreURI(effPrimaryURI, priCreds.Region, priCreds.AccessKeyID, priCreds.SecretAccessKey)
		if err != nil {
			return fmt.Errorf("open --objstore: %w", err)
		}
	}

	res, err := dr.ExecuteDRRecover(context.Background(), dr.DRRecoverRequest{
		PrimaryBackend:      primaryBackend,
		DRBackend:           drBackend,
		Prefix:              effPrefix,
		Region:              effRegion,
		RestoreDir:          effRestoreDir,
		DryRun:              effDryRun,
		PrimaryTimeout:      effPrimaryTimeout,
		RecoveryConcurrency: effConcurrency,
	})
	if err != nil {
		return err
	}

	receipt := drRecoverReceipt{
		DryRun:               res.DryRun,
		ClusterID:            res.ClusterID,
		Region:               res.Region,
		TSafe:                res.SafeHLC,
		TSafeString:          res.SafeHLC.String(),
		LimitingRangeID:      res.LimitingRangeID,
		FencedGeneration:     res.FencedGeneration,
		DRGeneration:         res.DRGeneration,
		ConsensusEpoch:       res.ConsensusEpoch,
		RecoveredRanges:      len(res.Ranges),
		WALSegmentsReplayed:  res.WALSegmentsReplayed,
		IntentsRolledForward: res.IntentsRolledForward,
		IntentsStripped:      res.IntentsStripped,
		RTO:                  res.Duration.String(),
		RTOMs:                float64(res.Duration.Microseconds()) / 1000.0,
		FailoverStats:        res.FailoverStats,
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(receipt)
}

func openObjStoreURI(rawURI, region, accessKey, secretKey string) (objstore.Backend, string, error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return nil, "", dr.ErrObjStoreRequired
	}
	if !strings.Contains(trimmed, "://") {
		b, err := objstore.NewFSBackend(filepath.Clean(trimmed))
		return b, "", err
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, "", fmt.Errorf("%w: parse URI %q: %v", dr.ErrInvalidConfig, trimmed, err)
	}
	switch strings.ToLower(u.Scheme) {
	case "file":
		dir := u.Path
		if u.Host != "" {
			dir = filepath.Join(u.Host, dir)
		}
		if strings.TrimSpace(dir) == "" {
			return nil, "", fmt.Errorf("%w: empty file:// directory in %q", dr.ErrInvalidConfig, trimmed)
		}
		b, err := objstore.NewFSBackend(filepath.Clean(dir))
		return b, "", err
	case "http", "https":
		return objstore.NewHTTPBackend(strings.TrimRight(trimmed, "/"), nil, nil), "", nil
	case "s3":
		bucket := strings.TrimSpace(u.Host)
		if bucket == "" {
			return nil, "", fmt.Errorf("%w: missing s3 bucket in %q", dr.ErrInvalidConfig, trimmed)
		}
		if (strings.TrimSpace(accessKey) == "") != (strings.TrimSpace(secretKey) == "") {
			return nil, "", fmt.Errorf("%w: incomplete s3 credentials for %q (access key and secret key must both be set)", dr.ErrInvalidConfig, trimmed)
		}
		b, err := objstore.NewS3Backend(region, bucket, accessKey, secretKey)
		return b, strings.Trim(u.Path, "/"), err
	case "r2":
		accountID := strings.TrimSpace(u.Host)
		parts := strings.SplitN(strings.Trim(u.Path, "/"), "/", 2)
		if accountID == "" || len(parts) == 0 || parts[0] == "" {
			return nil, "", fmt.Errorf("%w: expected r2://<account-id>/<bucket>[/<prefix>], got %q", dr.ErrInvalidConfig, trimmed)
		}
		if (strings.TrimSpace(accessKey) == "") != (strings.TrimSpace(secretKey) == "") {
			return nil, "", fmt.Errorf("%w: incomplete r2 credentials for %q (access key and secret key must both be set)", dr.ErrInvalidConfig, trimmed)
		}
		derivedPrefix := ""
		if len(parts) == 2 {
			derivedPrefix = parts[1]
		}
		b, err := objstore.NewR2Backend(accountID, parts[0], accessKey, secretKey)
		return b, derivedPrefix, err
	default:
		return nil, "", fmt.Errorf("%w: unsupported objstore scheme %q", dr.ErrInvalidConfig, u.Scheme)
	}
}
