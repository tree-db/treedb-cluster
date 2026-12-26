package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/dr"
	"github.com/tree-db/treedb-distributed/hlc"
)

func seedDRRecoverFixture(t *testing.T) (string, string) {
	t.Helper()
	ctx := t.Context()
	drDir := filepath.Join(t.TempDir(), "dr-bucket")
	if err := os.MkdirAll(drDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	drBackend, err := objstore.NewFSBackend(drDir)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	prefix := "cli1-dr-fixture"
	shipper, err := dr.NewAsyncWALShipper(dr.ShipperConfig{
		DRBackend:      drBackend,
		Prefix:         prefix,
		ClusterID:      "cli1-cluster",
		Region:         "us-east",
		DRGeneration:   1,
		ConsensusEpoch: 1,
	})
	if err != nil {
		t.Fatalf("NewAsyncWALShipper: %v", err)
	}
	defer func() { _ = shipper.Close() }()

	t1 := hlc.Timestamp{WallTime: 1_700_000_000_100_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_500_000_000, Logical: 1}
	if err := shipper.RegisterRange(ctx, dr.RangeBounds{RangeID: "range-01"}, t1); err != nil {
		t.Fatalf("RegisterRange: %v", err)
	}
	if err := shipper.Enqueue("range-01", dr.WALEntry{
		Kind: controlplane.WALEntryMVCCCommit, Index: 1, RecordTS: t1, CommitTS: t1,
		Key: []byte("k1"), Value: []byte("v1"),
	}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	_ = shipper.AdvanceClosedTimestamp("range-01", t2)
	if _, err := shipper.FlushOnce(ctx); err != nil {
		t.Fatalf("FlushOnce: %v", err)
	}
	return drDir, prefix
}

func TestDRRecover_ConfigFileEnvAndPermGuard(t *testing.T) {
	drDir, prefix := seedDRRecoverFixture(t)

	t.Run("config_file_0600_dry_run_succeeds", func(t *testing.T) {
		cfgPath := filepath.Join(t.TempDir(), "dr.json")
		cfgJSON := `{
			"objstore_dr_mirror": "file://` + filepath.ToSlash(drDir) + `",
			"prefix": "` + prefix + `",
			"region": "eu-central",
			"dry_run": true,
			"primary_timeout": "3s",
			"concurrency": 4,
			"dr_s3": {
				"region": "us-west-2",
				"access_key_id": "AKIA_CFG_ONLY",
				"secret_access_key": "SECRET_CFG_ONLY"
			}
		}`
		if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		var out, errOut bytes.Buffer
		if err := runDRRecoverWithIO([]string{"-config", cfgPath}, &out, &errOut); err != nil {
			t.Fatalf("runDRRecoverWithIO(-config 0600): %v", err)
		}
		if errOut.Len() != 0 {
			t.Fatalf("expected no stderr warning when using -config, got %q", errOut.String())
		}
		var receipt drRecoverReceipt
		if err := json.Unmarshal(out.Bytes(), &receipt); err != nil {
			t.Fatalf("unmarshal receipt: %v (raw=%s)", err, out.String())
		}
		if !receipt.DryRun || receipt.Region != "eu-central" || receipt.RecoveredRanges != 1 {
			t.Fatalf("unexpected receipt: %+v", receipt)
		}
		// Never leak secrets into stdout or stderr.
		combined := out.String() + errOut.String()
		if strings.Contains(combined, "AKIA_CFG_ONLY") || strings.Contains(combined, "SECRET_CFG_ONLY") {
			t.Fatalf("secret leaked in output: %q", combined)
		}
	})

	t.Run("config_file_0644_with_secrets_fails_closed", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("unix permission bits not applicable on windows")
		}
		cfgPath := filepath.Join(t.TempDir(), "dr-insecure.json")
		cfgJSON := `{
			"objstore_dr_mirror": "file://` + filepath.ToSlash(drDir) + `",
			"prefix": "` + prefix + `",
			"dry_run": true,
			"dr_s3": {
				"access_key_id": "AKIA_LEAKED",
				"secret_access_key": "SUPER_SECRET_LEAKED"
			}
		}`
		if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		// Explicitly chmod in case umask masked bits.
		if err := os.Chmod(cfgPath, 0o644); err != nil {
			t.Fatalf("Chmod: %v", err)
		}
		var out, errOut bytes.Buffer
		err := runDRRecoverWithIO([]string{"-config", cfgPath}, &out, &errOut)
		if err == nil {
			t.Fatalf("expected error for 0644 config containing secrets")
		}
		if !errors.Is(err, dr.ErrInvalidConfig) {
			t.Fatalf("expected dr.ErrInvalidConfig, got %v", err)
		}
		if strings.Contains(err.Error(), "AKIA_LEAKED") || strings.Contains(err.Error(), "SUPER_SECRET_LEAKED") {
			t.Fatalf("secret leaked in error message: %v", err)
		}

		// Duplicate key erasing a preceding plaintext secret MUST still fail closed on 0644!
		dupPath := filepath.Join(t.TempDir(), "dr-dup-secret.json")
		dupJSON := `{"objstore_dr_mirror":"file://` + filepath.ToSlash(drDir) + `","dry_run":true,"dr_s3":{"secret_access_key":"DUP_SECRET_VAL","secret_access_key":""}}`
		if err := os.WriteFile(dupPath, []byte(dupJSON), 0o644); err != nil {
			t.Fatalf("WriteFile(dup): %v", err)
		}
		if err := os.Chmod(dupPath, 0o644); err != nil {
			t.Fatalf("Chmod(dup): %v", err)
		}
		var dupOut, dupErr bytes.Buffer
		err = runDRRecoverWithIO([]string{"-config", dupPath}, &dupOut, &dupErr)
		if !errors.Is(err, dr.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for 0644 duplicate-key secret bypass attempt, got %v", err)
		}
	})

	t.Run("config_unknown_field_and_invalid_timeout_fail_closed", func(t *testing.T) {
		badUnknown := filepath.Join(t.TempDir(), "unknown.json")
		if err := os.WriteFile(badUnknown, []byte(`{"objstore_dr_mirror":"file://`+filepath.ToSlash(drDir)+`","bogus_field":1}`), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		var out, errOut bytes.Buffer
		if err := runDRRecoverWithIO([]string{"-config", badUnknown}, &out, &errOut); !errors.Is(err, dr.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for unknown field, got %v", err)
		}

		badTimeout := filepath.Join(t.TempDir(), "badtimeout.json")
		if err := os.WriteFile(badTimeout, []byte(`{"objstore_dr_mirror":"file://`+filepath.ToSlash(drDir)+`","primary_timeout":"notaduration"}`), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if err := runDRRecoverWithIO([]string{"-config", badTimeout}, &out, &errOut); !errors.Is(err, dr.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for invalid primary_timeout, got %v", err)
		}
	})

	t.Run("env_precedence_over_config_and_r2_fallback", func(t *testing.T) {
		cfg := drS3Creds{Region: "us-east-1", AccessKeyID: "AK_CFG", SecretAccessKey: "SK_CFG"}
		t.Setenv("TREEDB_DR_S3_REGION", "eu-west-1")
		t.Setenv("TREEDB_DR_S3_ACCESS_KEY", "AK_ENV")
		t.Setenv("TREEDB_DR_S3_SECRET_KEY", "SK_ENV")
		t.Setenv("R2_ACCESS_KEY_ID", "AK_R2")
		t.Setenv("R2_SECRET_ACCESS_KEY", "SK_R2")

		// Env overrides config.
		got := resolveDRCreds("s3://bucket/p", true, cfg, drS3Creds{}, map[string]bool{})
		if got.Region != "eu-west-1" || got.AccessKeyID != "AK_ENV" || got.SecretAccessKey != "SK_ENV" {
			t.Fatalf("env did not override config: %+v", got)
		}
		// Explicit CLI flag overrides env.
		got = resolveDRCreds("s3://bucket/p", true, cfg, drS3Creds{AccessKeyID: "AK_CLI", SecretAccessKey: "SK_CLI"}, map[string]bool{
			"dr-s3-access-key": true,
			"dr-s3-secret-key": true,
		})
		if got.AccessKeyID != "AK_CLI" || got.SecretAccessKey != "SK_CLI" || got.Region != "eu-west-1" {
			t.Fatalf("CLI flag did not override env: %+v", got)
		}

		// R2 fallback when TREEDB_* env and config/flag are empty.
		t.Setenv("TREEDB_DR_S3_ACCESS_KEY", "")
		t.Setenv("TREEDB_DR_S3_SECRET_KEY", "")
		gotR2 := resolveDRCreds("r2://acct123/mybucket/pfx", true, drS3Creds{}, drS3Creds{}, map[string]bool{})
		if gotR2.AccessKeyID != "AK_R2" || gotR2.SecretAccessKey != "SK_R2" {
			t.Fatalf("expected R2_* fallback for r2:// URI, got %+v", gotR2)
		}
		// Non-r2 scheme must NOT pull R2_* fallback.
		gotS3 := resolveDRCreds("s3://mybucket/pfx", true, drS3Creds{}, drS3Creds{}, map[string]bool{})
		if gotS3.AccessKeyID != "" || gotS3.SecretAccessKey != "" {
			t.Fatalf("s3:// URI unexpectedly used R2_* fallback: %+v", gotS3)
		}
		// Explicitly empty CLI credential flags MUST NOT silently fall back to R2_* env vars.
		gotEmptyFlag := resolveDRCreds("r2://acct123/mybucket/pfx", true, drS3Creds{}, drS3Creds{AccessKeyID: "", SecretAccessKey: ""}, map[string]bool{
			"dr-s3-access-key": true,
			"dr-s3-secret-key": true,
		})
		if gotEmptyFlag.AccessKeyID != "" || gotEmptyFlag.SecretAccessKey != "" {
			t.Fatalf("explicitly empty CLI flags unexpectedly fell back to R2_*: %+v", gotEmptyFlag)
		}
		// Partial explicitly empty flag must not mix with ambient R2_* for that field.
		gotMixed := resolveDRCreds("r2://acct123/mybucket/pfx", true, drS3Creds{}, drS3Creds{AccessKeyID: "AK_EXPLICIT", SecretAccessKey: ""}, map[string]bool{
			"dr-s3-access-key": true,
			"dr-s3-secret-key": true,
		})
		if gotMixed.AccessKeyID != "AK_EXPLICIT" || gotMixed.SecretAccessKey != "" {
			t.Fatalf("explicit empty secret flag unexpectedly pulled ambient R2 secret: %+v", gotMixed)
		}
		// Setting ONLY one credential flag (counterpart genuinely absent from setFlags)
		// must NOT pair with ambient R2_* credentials.
		gotSingleFlag := resolveDRCreds("r2://acct123/mybucket/pfx", true, drS3Creds{}, drS3Creds{AccessKeyID: "AK_ONLY_FLAG"}, map[string]bool{
			"dr-s3-access-key": true,
		})
		if gotSingleFlag.AccessKeyID != "AK_ONLY_FLAG" || gotSingleFlag.SecretAccessKey != "" {
			t.Fatalf("single CLI access-key flag unexpectedly paired with ambient R2 secret: %+v", gotSingleFlag)
		}
		// Partial config or TREEDB_* env credential must NOT pair with ambient R2_*.
		gotSingleCfg := resolveDRCreds("r2://acct123/mybucket/pfx", true, drS3Creds{AccessKeyID: "AK_ONLY_CFG"}, drS3Creds{}, map[string]bool{})
		if gotSingleCfg.AccessKeyID != "AK_ONLY_CFG" || gotSingleCfg.SecretAccessKey != "" {
			t.Fatalf("single config access key unexpectedly paired with ambient R2 secret: %+v", gotSingleCfg)
		}
		t.Setenv("TREEDB_DR_S3_ACCESS_KEY", "AK_ONLY_ENV")
		gotSingleEnv := resolveDRCreds("r2://acct123/mybucket/pfx", true, drS3Creds{}, drS3Creds{}, map[string]bool{})
		if gotSingleEnv.AccessKeyID != "AK_ONLY_ENV" || gotSingleEnv.SecretAccessKey != "" {
			t.Fatalf("single TREEDB_* env access key unexpectedly paired with ambient R2 secret: %+v", gotSingleEnv)
		}
		// Partial TREEDB_* env rotation over a complete -config pair must NOT mix new ID with stale config secret.
		gotRotatedEnv := resolveDRCreds("s3://mybucket/pfx", true, cfg, drS3Creds{}, map[string]bool{})
		if gotRotatedEnv.AccessKeyID != "AK_ONLY_ENV" || gotRotatedEnv.SecretAccessKey != "" || gotRotatedEnv.Region != "eu-west-1" {
			t.Fatalf("partial TREEDB_* env rotation unexpectedly mixed with config secret: %+v", gotRotatedEnv)
		}
		t.Setenv("TREEDB_DR_S3_ACCESS_KEY", "")
		// Partial single CLI flag over a complete -config pair must NOT mix new CLI ID with stale config secret.
		gotRotatedFlag := resolveDRCreds("s3://mybucket/pfx", true, cfg, drS3Creds{AccessKeyID: "AK_ONLY_CLI"}, map[string]bool{
			"dr-s3-access-key": true,
		})
		if gotRotatedFlag.AccessKeyID != "AK_ONLY_CLI" || gotRotatedFlag.SecretAccessKey != "" {
			t.Fatalf("partial CLI flag unexpectedly mixed with config secret: %+v", gotRotatedFlag)
		}
		// Incomplete credential pairs must fail closed in openObjStoreURI without leaking secrets.
		if _, _, err := openObjStoreURI("r2://acct123/mybucket/pfx", "", "AK_ONLY_FLAG", ""); !errors.Is(err, dr.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for incomplete r2 pair, got %v", err)
		}
		if _, _, err := openObjStoreURI("s3://mybucket/pfx", "us-east-1", "", "SECRET_ONLY_LEAK_CHECK"); !errors.Is(err, dr.ErrInvalidConfig) || strings.Contains(err.Error(), "SECRET_ONLY_LEAK_CHECK") {
			t.Fatalf("expected secret-free ErrInvalidConfig for incomplete s3 pair, got %v", err)
		}
	})

	t.Run("oversized_config_exceeding_1MiB_fails_closed", func(t *testing.T) {
		bigPath := filepath.Join(t.TempDir(), "oversized.json")
		pad := strings.Repeat(" ", (1<<20)+16)
		body := `{"objstore_dr_mirror":"file://` + filepath.ToSlash(drDir) + `"}` + pad + `{"trailing":1}`
		if err := os.WriteFile(bigPath, []byte(body), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		var out, errOut bytes.Buffer
		if err := runDRRecoverWithIO([]string{"-config", bigPath}, &out, &errOut); !errors.Is(err, dr.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for >1 MiB config, got %v", err)
		}
	})

	t.Run("null_json_config_fails_closed_even_with_cli_flags", func(t *testing.T) {
		nullPath := filepath.Join(t.TempDir(), "null.json")
		if err := os.WriteFile(nullPath, []byte("null\n"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		var out, errOut bytes.Buffer
		err := runDRRecoverWithIO([]string{
			"-config", nullPath,
			"-objstore-dr-mirror", "file://" + drDir,
			"-prefix", prefix,
			"-restore-dir", filepath.Join(t.TempDir(), "restore"),
		}, &out, &errOut)
		if !errors.Is(err, dr.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for JSON null config, got %v", err)
		}
	})

	t.Run("empty_prefix_flag_preserves_nonempty_objstore_prefix_alias", func(t *testing.T) {
		var out, errOut bytes.Buffer
		err := runDRRecoverWithIO([]string{
			"--objstore-dr-mirror", "file://" + drDir,
			"--prefix=",
			"--objstore-prefix", prefix,
			"--dry-run",
		}, &out, &errOut)
		if err != nil {
			t.Fatalf("expected --prefix= --objstore-prefix=%s to succeed, got %v", prefix, err)
		}
		var receipt drRecoverReceipt
		if err := json.Unmarshal(out.Bytes(), &receipt); err != nil {
			t.Fatalf("unmarshal receipt: %v", err)
		}
		if receipt.RecoveredRanges != 1 {
			t.Fatalf("RecoveredRanges = %d, want 1", receipt.RecoveredRanges)
		}
	})

	t.Run("cli_secret_flags_emit_deprecation_warning_without_leaking_secrets", func(t *testing.T) {
		var out, errOut bytes.Buffer
		secretVal := "TOP_SECRET_VALUE_999"
		keyVal := "AKIA_FLAG_VALUE_888"
		err := runDRRecoverWithIO([]string{
			"--objstore-dr-mirror", "file://" + drDir,
			"--prefix", prefix,
			"--dry-run",
			"--dr-s3-access-key", keyVal,
			"--dr-s3-secret-key", secretVal,
		}, &out, &errOut)
		if err != nil {
			t.Fatalf("runDRRecoverWithIO with deprecated flags: %v", err)
		}
		warn := errOut.String()
		if !strings.Contains(strings.ToLower(warn), "deprecated") || !strings.Contains(warn, "-config") {
			t.Fatalf("expected deprecation warning mentioning -config on stderr, got %q", warn)
		}
		if strings.Contains(warn, secretVal) || strings.Contains(warn, keyVal) ||
			strings.Contains(out.String(), secretVal) || strings.Contains(out.String(), keyVal) {
			t.Fatalf("secret leaked in stdout/stderr! stdout=%q stderr=%q", out.String(), warn)
		}
	})

	t.Run("config_s3_creds_not_required_for_http_backend", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.NotFound(w, r)
		}))
		defer srv.Close()
		b, pfx, err := openObjStoreURI(srv.URL, "", "", "")
		if err != nil || b == nil || pfx != "" {
			t.Fatalf("openObjStoreURI(http): b=%v pfx=%q err=%v", b, pfx, err)
		}
	})
}
