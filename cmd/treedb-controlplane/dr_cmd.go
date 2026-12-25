package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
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

func runDRRecover(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("treedb-controlplane dr-recover", flag.ContinueOnError)
	if out == nil {
		out = os.Stdout
	}
	fs.SetOutput(io.Discard)
	var (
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
		s3AccessKey    = fs.String("s3-access-key", "", "AWS S3 access key ID for --objstore")
		s3SecretKey    = fs.String("s3-secret-key", "", "AWS S3 secret access key for --objstore")
		drS3Region     = fs.String("dr-s3-region", "", "AWS S3 / R2 region for --objstore-dr-mirror")
		drS3AccessKey  = fs.String("dr-s3-access-key", "", "AWS S3 / R2 access key ID for --objstore-dr-mirror")
		drS3SecretKey  = fs.String("dr-s3-secret-key", "", "AWS S3 / R2 secret access key for --objstore-dr-mirror")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("%w: unexpected positional arguments: %v", dr.ErrInvalidConfig, fs.Args())
	}
	if strings.TrimSpace(*drMirrorURI) == "" {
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
	effPrefix := pFlag
	if effPrefix == "" {
		effPrefix = pAlias
	}

	drBackend, drDerivedPrefix, err := openObjStoreURI(*drMirrorURI, *drS3Region, *drS3AccessKey, *drS3SecretKey)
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
	if strings.TrimSpace(*primaryURI) != "" {
		primaryBackend, _, err = openObjStoreURI(*primaryURI, *s3Region, *s3AccessKey, *s3SecretKey)
		if err != nil {
			return fmt.Errorf("open --objstore: %w", err)
		}
	}

	res, err := dr.ExecuteDRRecover(context.Background(), dr.DRRecoverRequest{
		PrimaryBackend:      primaryBackend,
		DRBackend:           drBackend,
		Prefix:              effPrefix,
		Region:              strings.TrimSpace(*region),
		RestoreDir:          strings.TrimSpace(*restoreDir),
		DryRun:              *dryRun,
		PrimaryTimeout:      *primaryTimeout,
		RecoveryConcurrency: *concurrency,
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
		b, err := objstore.NewS3Backend(region, bucket, accessKey, secretKey)
		return b, strings.Trim(u.Path, "/"), err
	case "r2":
		accountID := strings.TrimSpace(u.Host)
		parts := strings.SplitN(strings.Trim(u.Path, "/"), "/", 2)
		if accountID == "" || len(parts) == 0 || parts[0] == "" {
			return nil, "", fmt.Errorf("%w: expected r2://<account-id>/<bucket>[/<prefix>], got %q", dr.ErrInvalidConfig, trimmed)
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
