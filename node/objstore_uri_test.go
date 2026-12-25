package node

import (
	"errors"
	"testing"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestParseObjStoreURI_S3AndR2AndFS(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name         string
		uri          string
		wantEndpoint string
		wantPrefix   string
		wantFSDir    string
		wantRegion   string
		wantErr      bool
	}{
		{
			name: "empty disables objstore",
			uri:  "",
		},
		{
			name:         "s3 custom endpoint with prefix and region",
			uri:          "s3://treedb-prod/cluster-a/us-west?endpoint=http://127.0.0.1:9000&region=us-west-2",
			wantEndpoint: "http://127.0.0.1:9000/treedb-prod",
			wantPrefix:   "cluster-a/us-west",
			wantRegion:   "us-west-2",
		},
		{
			name:         "s3 default AWS virtual host",
			uri:          "s3://my-bucket/prod-prefix?region=eu-west-1",
			wantEndpoint: "https://my-bucket.s3.eu-west-1.amazonaws.com",
			wantPrefix:   "prod-prefix",
			wantRegion:   "eu-west-1",
		},
		{
			name:         "s3 default AWS path style",
			uri:          "s3://my-bucket/prod-prefix?region=us-east-1&path_style=true",
			wantEndpoint: "https://s3.us-east-1.amazonaws.com/my-bucket",
			wantPrefix:   "prod-prefix",
			wantRegion:   "us-east-1",
		},
		{
			name:         "r2 account host URI",
			uri:          "r2://acct99.r2.cloudflarestorage.com/treedb-r2/prod/ranges",
			wantEndpoint: "https://acct99.r2.cloudflarestorage.com/treedb-r2",
			wantPrefix:   "prod/ranges",
			wantRegion:   "auto",
		},
		{
			name:         "r2 bucket with account query",
			uri:          "r2://treedb-r2/prod?account=acct99",
			wantEndpoint: "https://acct99.r2.cloudflarestorage.com/treedb-r2",
			wantPrefix:   "prod",
			wantRegion:   "auto",
		},
		{
			name:         "r2 custom mock endpoint",
			uri:          "r2://treedb-r2/test?endpoint=http://127.0.0.1:9100",
			wantEndpoint: "http://127.0.0.1:9100/treedb-r2",
			wantPrefix:   "test",
			wantRegion:   "auto",
		},
		{
			name:       "file URI with prefix",
			uri:        "file:///var/lib/treedb/objstore?prefix=cluster-1",
			wantFSDir:  "/var/lib/treedb/objstore",
			wantPrefix: "cluster-1",
		},
		{
			name:    "reject unsupported scheme",
			uri:     "gcs://bucket/prefix",
			wantErr: true,
		},
		{
			name:    "reject s3 missing bucket",
			uri:     "s3:///only-prefix",
			wantErr: true,
		},
		{
			name:    "reject r2 missing account and endpoint",
			uri:     "r2://my-bucket/prefix",
			wantErr: true,
		},
		{
			name:    "reject r2 with both account and endpoint",
			uri:     "r2://my-bucket/prefix?account=a1&endpoint=http://127.0.0.1:9000",
			wantErr: true,
		},
		{
			name:    "reject file URI with non-empty host",
			uri:     "file://remote-host/var/lib/treedb",
			wantErr: true,
		},
		{
			name:    "reject unknown query param",
			uri:     "s3://my-bucket/prefix?bogus=1",
			wantErr: true,
		},
		{
			name:    "reject prefix traversal",
			uri:     "s3://my-bucket/good/../escape",
			wantErr: true,
		},
		{
			name:    "reject URL fragment",
			uri:     "s3://my-bucket/prefix#frag",
			wantErr: true,
		},
		{
			name:    "reject file path traversal",
			uri:     "file:///var/lib/../../etc",
			wantErr: true,
		},
		{
			name:    "reject file backslash",
			uri:     "file:///var/lib\\escape",
			wantErr: true,
		},
		{
			name:    "reject s3 bucket with colon port injection",
			uri:     "s3://bkt:9000/p",
			wantErr: true,
		},
		{
			name:    "reject s3 bucket with dotdot",
			uri:     "s3://bad..bucket/p",
			wantErr: true,
		},
		{
			name:    "reject r2 account with colon",
			uri:     "r2://bkt/p?account=acct:123",
			wantErr: true,
		},
		{
			name:    "reject r2 host account with colon",
			uri:     "r2://acct:123.r2.cloudflarestorage.com/bkt/p",
			wantErr: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseObjStoreURI(tc.uri)
			if tc.wantErr {
				if !errors.Is(err, virtuallog.ErrInvalidConfig) {
					t.Fatalf("ParseObjStoreURI(%q) err=%v, want ErrInvalidConfig", tc.uri, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseObjStoreURI(%q) unexpected err: %v", tc.uri, err)
			}
			if got.Endpoint != tc.wantEndpoint {
				t.Errorf("Endpoint=%q want %q", got.Endpoint, tc.wantEndpoint)
			}
			if got.Prefix != tc.wantPrefix {
				t.Errorf("Prefix=%q want %q", got.Prefix, tc.wantPrefix)
			}
			if got.FSDir != tc.wantFSDir {
				t.Errorf("FSDir=%q want %q", got.FSDir, tc.wantFSDir)
			}
			if got.Region != tc.wantRegion {
				t.Errorf("Region=%q want %q", got.Region, tc.wantRegion)
			}
		})
	}
}

func TestApplyObjStoreURI_ConflictsAndLegacyCompat(t *testing.T) {
	t.Parallel()

	// Conflicting -objstore + -s3-endpoint must fail closed.
	cfg := S3Config{Endpoint: "http://127.0.0.1:9000"}
	if err := ApplyObjStoreURI(&cfg, "s3://bucket/p?endpoint=http://127.0.0.1:9001", map[string]bool{
		"objstore":    true,
		"s3-endpoint": true,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected conflict error for -objstore + -s3-endpoint, got %v", err)
	}

	// Conflicting -objstore + -s3-fs-dir must fail closed.
	cfg = S3Config{FSDir: "/tmp/a"}
	if err := ApplyObjStoreURI(&cfg, "file:///tmp/b", map[string]bool{
		"objstore":  true,
		"s3-fs-dir": true,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected conflict error for -objstore + -s3-fs-dir, got %v", err)
	}

	// Conflicting -objstore prefix + different -s3-prefix must fail closed.
	cfg = S3Config{Prefix: "other-prefix"}
	if err := ApplyObjStoreURI(&cfg, "s3://bucket/uri-prefix?endpoint=http://127.0.0.1:9000", map[string]bool{
		"objstore":  true,
		"s3-prefix": true,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected conflict error for differing -s3-prefix, got %v", err)
	}

	// Conflicting -objstore ?region=... + different -s3-region must fail closed.
	cfg = S3Config{Region: "eu-west-1"}
	if err := ApplyObjStoreURI(&cfg, "s3://bucket/uri-prefix?endpoint=http://127.0.0.1:9000&region=us-west-2", map[string]bool{
		"objstore":  true,
		"s3-region": true,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected conflict error for differing -s3-region, got %v", err)
	}

	// Conflicting -objstore ?access_key=... + different -s3-access-key must fail closed.
	cfg = S3Config{AccessKeyID: "AKIA_FLAG"}
	if err := ApplyObjStoreURI(&cfg, "s3://bucket/uri-prefix?endpoint=http://127.0.0.1:9000&access_key=AKIA_URI", map[string]bool{
		"objstore":      true,
		"s3-access-key": true,
	}); !errors.Is(err, virtuallog.ErrInvalidConfig) {
		t.Fatalf("expected conflict error for differing -s3-access-key, got %v", err)
	}

	// Compatible: -objstore supplies endpoint/prefix while -s3-access-key / -s3-secret-key supply creds.
	cfg = S3Config{AccessKeyID: "AKIA123", SecretAccessKey: "SECRET456"}
	if err := ApplyObjStoreURI(&cfg, "r2://acct1.r2.cloudflarestorage.com/my-bucket/prod", map[string]bool{
		"objstore":      true,
		"s3-access-key": true,
		"s3-secret-key": true,
	}); err != nil {
		t.Fatalf("compatible creds + -objstore failed: %v", err)
	}
	if cfg.Endpoint != "https://acct1.r2.cloudflarestorage.com/my-bucket" || cfg.Prefix != "prod" || cfg.Region != "auto" || cfg.AccessKeyID != "AKIA123" || cfg.SecretAccessKey != "SECRET456" {
		t.Fatalf("unexpected merged S3Config: %+v", cfg)
	}
}
