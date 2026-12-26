package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestTreeDBNodeCLI_LocalityAndClockFlags(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		cfg, err := parseNodeConfig([]string{
			"-data-dir=" + t.TempDir(),
		})
		if err != nil {
			t.Fatalf("parseNodeConfig(defaults): %v", err)
		}
		if cfg.Locality != "" {
			t.Fatalf("default Locality = %q, want empty", cfg.Locality)
		}
		if cfg.ClockSource != string(hlc.ClockSourceNTP) {
			t.Fatalf("default ClockSource = %q, want %q", cfg.ClockSource, hlc.ClockSourceNTP)
		}
		if cfg.ClockMaxOffset != hlc.DefaultMaxOffset {
			t.Fatalf("default ClockMaxOffset = %s, want %s", cfg.ClockMaxOffset, hlc.DefaultMaxOffset)
		}
	})

	t.Run("explicit_flags", func(t *testing.T) {
		cfg, err := parseNodeConfig([]string{
			"-data-dir=" + t.TempDir(),
			"-locality=region=us-east,zone=us-east-1a",
			"-clock-source=auto",
			"-clock-max-offset=100ms",
		})
		if err != nil {
			t.Fatalf("parseNodeConfig(explicit): %v", err)
		}
		if cfg.Locality != "region=us-east,zone=us-east-1a" {
			t.Fatalf("Locality = %q, want %q", cfg.Locality, "region=us-east,zone=us-east-1a")
		}
		if cfg.ClockSource != "auto" {
			t.Fatalf("ClockSource = %q, want %q", cfg.ClockSource, "auto")
		}
		if cfg.ClockMaxOffset != 100*time.Millisecond {
			t.Fatalf("ClockMaxOffset = %s, want 100ms", cfg.ClockMaxOffset)
		}
	})

	t.Run("config_file_and_cli_precedence", func(t *testing.T) {
		dir := t.TempDir()
		cfgFile := filepath.Join(dir, "node.json")
		raw := `{
			"data_dir": "` + filepath.ToSlash(dir) + `",
			"locality": "region=eu-west,zone=eu-west-1b",
			"clock_source": "auto",
			"clock_max_offset": 120000000
		}`
		if err := os.WriteFile(cfgFile, []byte(raw), 0o600); err != nil {
			t.Fatalf("write config file: %v", err)
		}

		// Without CLI overrides, JSON config file values win.
		cfgFromFile, err := parseNodeConfig([]string{"-config=" + cfgFile})
		if err != nil {
			t.Fatalf("parseNodeConfig(file): %v", err)
		}
		if cfgFromFile.Locality != "region=eu-west,zone=eu-west-1b" {
			t.Fatalf("file Locality = %q", cfgFromFile.Locality)
		}
		if cfgFromFile.ClockSource != "auto" {
			t.Fatalf("file ClockSource = %q", cfgFromFile.ClockSource)
		}
		if cfgFromFile.ClockMaxOffset != 120*time.Millisecond {
			t.Fatalf("file ClockMaxOffset = %s, want 120ms", cfgFromFile.ClockMaxOffset)
		}

		// Explicit CLI flags override JSON config file values.
		cfgOverride, err := parseNodeConfig([]string{
			"-config=" + cfgFile,
			"-locality=region=ap-south,zone=ap-south-1a",
			"-clock-source=ntp",
			"-clock-max-offset=80ms",
		})
		if err != nil {
			t.Fatalf("parseNodeConfig(override): %v", err)
		}
		if cfgOverride.Locality != "region=ap-south,zone=ap-south-1a" {
			t.Fatalf("override Locality = %q", cfgOverride.Locality)
		}
		if cfgOverride.ClockSource != "ntp" {
			t.Fatalf("override ClockSource = %q", cfgOverride.ClockSource)
		}
		if cfgOverride.ClockMaxOffset != 80*time.Millisecond {
			t.Fatalf("override ClockMaxOffset = %s, want 80ms", cfgOverride.ClockMaxOffset)
		}
	})

	t.Run("invalid_flags_fail_closed", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
		}{
			{
				name: "invalid_locality",
				args: []string{"-data-dir=" + t.TempDir(), "-locality=bad-locality"},
			},
			{
				name: "invalid_clock_source",
				args: []string{"-data-dir=" + t.TempDir(), "-clock-source=gps"},
			},
			{
				name: "negative_clock_max_offset",
				args: []string{"-data-dir=" + t.TempDir(), "-clock-max-offset=-5ms"},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := parseNodeConfig(tc.args)
				if !errors.Is(err, virtuallog.ErrInvalidConfig) {
					t.Fatalf("%s: expected ErrInvalidConfig, got %v", tc.name, err)
				}
			})
		}
	})
}

func TestTreeDBNodeCLI_QueryOnlyFlags(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		cfg, err := parseNodeConfig([]string{"-data-dir=" + t.TempDir()})
		if err != nil {
			t.Fatalf("parseNodeConfig(defaults): %v", err)
		}
		if cfg.QueryDatabase != "" || cfg.QueryMaxStaleness != 0 || cfg.QueryPerRangePrefix {
			t.Fatalf("unexpected defaults: db=%q staleness=%s perRangePrefix=%v",
				cfg.QueryDatabase, cfg.QueryMaxStaleness, cfg.QueryPerRangePrefix)
		}
	})

	t.Run("explicit_flags", func(t *testing.T) {
		cfg, err := parseNodeConfig([]string{
			"-data-dir=" + t.TempDir(),
			"-mode=cloud-cold",
			"-role=query-only",
			"-s3-fs-dir=" + t.TempDir(),
			"-query-database=analytics_v1",
			"-query-max-staleness=250ms",
		})
		if err != nil {
			t.Fatalf("parseNodeConfig(explicit): %v", err)
		}
		if cfg.QueryDatabase != "analytics_v1" {
			t.Fatalf("QueryDatabase = %q, want analytics_v1", cfg.QueryDatabase)
		}
		if cfg.QueryMaxStaleness != 250*time.Millisecond {
			t.Fatalf("QueryMaxStaleness = %s, want 250ms", cfg.QueryMaxStaleness)
		}
		if cfg.QueryPerRangePrefix {
			t.Fatalf("QueryPerRangePrefix = true, want false")
		}

		cfgPRP, err := parseNodeConfig([]string{
			"-data-dir=" + t.TempDir(),
			"-mode=cloud-cold",
			"-role=query-only",
			"-s3-fs-dir=" + t.TempDir(),
			"-query-per-range-prefix=true",
		})
		if err != nil {
			t.Fatalf("parseNodeConfig(per-range-prefix): %v", err)
		}
		if !cfgPRP.QueryPerRangePrefix {
			t.Fatalf("QueryPerRangePrefix = false, want true")
		}
	})

	t.Run("config_file_and_cli_precedence", func(t *testing.T) {
		dir := t.TempDir()
		s3Dir := t.TempDir()
		cfgFile := filepath.Join(dir, "node.json")
		raw := `{
			"mode": "cloud-cold",
			"role": "query-only",
			"data_dir": "` + filepath.ToSlash(dir) + `",
			"s3": {"fs_dir": "` + filepath.ToSlash(s3Dir) + `"},
			"query_database": "from_file",
			"query_max_staleness": 300000000
		}`
		if err := os.WriteFile(cfgFile, []byte(raw), 0o600); err != nil {
			t.Fatalf("write config file: %v", err)
		}

		cfgFromFile, err := parseNodeConfig([]string{"-config=" + cfgFile})
		if err != nil {
			t.Fatalf("parseNodeConfig(file): %v", err)
		}
		if cfgFromFile.QueryDatabase != "from_file" ||
			cfgFromFile.QueryMaxStaleness != 300*time.Millisecond ||
			cfgFromFile.QueryPerRangePrefix {
			t.Fatalf("file query config mismatch: db=%q staleness=%s perRangePrefix=%v",
				cfgFromFile.QueryDatabase, cfgFromFile.QueryMaxStaleness, cfgFromFile.QueryPerRangePrefix)
		}

		cfgOverride, err := parseNodeConfig([]string{
			"-config=" + cfgFile,
			"-query-database=from_cli",
			"-query-max-staleness=50ms",
		})
		if err != nil {
			t.Fatalf("parseNodeConfig(override): %v", err)
		}
		if cfgOverride.QueryDatabase != "from_cli" ||
			cfgOverride.QueryMaxStaleness != 50*time.Millisecond {
			t.Fatalf("override query config mismatch: db=%q staleness=%s",
				cfgOverride.QueryDatabase, cfgOverride.QueryMaxStaleness)
		}
	})

	t.Run("invalid_query_flags_fail_closed", func(t *testing.T) {
		_, err := parseNodeConfig([]string{
			"-data-dir=" + t.TempDir(),
			"-mode=cloud-cold",
			"-role=query-only",
			"-s3-fs-dir=" + t.TempDir(),
			"-query-max-staleness=-10ms",
		})
		if !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for negative -query-max-staleness, got %v", err)
		}
		_, err = parseNodeConfig([]string{
			"-data-dir=" + t.TempDir(),
			"-mode=cloud-cold",
			"-role=query-only",
			"-s3-fs-dir=" + t.TempDir(),
			"-query-database=analytics_v1",
			"-query-per-range-prefix=true",
		})
		if !errors.Is(err, virtuallog.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig when combining -query-database and -query-per-range-prefix, got %v", err)
		}
	})
}

func TestTreeDBNodeCLI_AsyncCRDTFlags(t *testing.T) {
	t.Run("disabled_by_default", func(t *testing.T) {
		cfg, err := parseNodeConfig([]string{"-data-dir=" + t.TempDir()})
		if err != nil {
			t.Fatalf("parseNodeConfig(defaults): %v", err)
		}
		if cfg.AsyncCRDT.Region != "" || len(cfg.AsyncCRDT.Peers) != 0 || cfg.AsyncCRDT.RepairInterval != nil {
			t.Fatalf("unexpected non-empty async CRDT defaults: %+v", cfg.AsyncCRDT)
		}
	})

	t.Run("explicit_flags", func(t *testing.T) {
		cfg, err := parseNodeConfig([]string{
			"-data-dir=" + t.TempDir(),
			"-async-crdt-region=us-east",
			"-async-crdt-table=profiles",
			"-async-crdt-policy=CRDT",
			"-async-crdt-peers=eu-west=http://10.0.0.2:8080,ap-south=http://10.0.0.3:8080",
			"-async-crdt-repair-interval=15s",
		})
		if err != nil {
			t.Fatalf("parseNodeConfig(explicit): %v", err)
		}
		if cfg.AsyncCRDT.Region != "us-east" || cfg.AsyncCRDT.Table != "profiles" || cfg.AsyncCRDT.Policy != "CRDT" {
			t.Fatalf("unexpected async CRDT config: %+v", cfg.AsyncCRDT)
		}
		if cfg.AsyncCRDT.Peers["eu-west"] != "http://10.0.0.2:8080" || cfg.AsyncCRDT.Peers["ap-south"] != "http://10.0.0.3:8080" {
			t.Fatalf("unexpected async CRDT peers: %+v", cfg.AsyncCRDT.Peers)
		}
		if cfg.AsyncCRDT.RepairInterval == nil || *cfg.AsyncCRDT.RepairInterval != 15*time.Second {
			t.Fatalf("unexpected repair interval: %v", cfg.AsyncCRDT.RepairInterval)
		}
	})

	t.Run("invalid_flags_fail_closed", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
		}{
			{
				name: "policy_without_region",
				args: []string{"-data-dir=" + t.TempDir(), "-async-crdt-policy=LWW_FIELD"},
			},
			{
				name: "negative_repair_interval",
				args: []string{"-data-dir=" + t.TempDir(), "-async-crdt-region=us-east", "-async-crdt-repair-interval=-1s"},
			},
			{
				name: "bad_peers_syntax",
				args: []string{"-data-dir=" + t.TempDir(), "-async-crdt-region=us-east", "-async-crdt-peers=missing-equals"},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := parseNodeConfig(tc.args); !errors.Is(err, virtuallog.ErrInvalidConfig) {
					t.Fatalf("%s: expected ErrInvalidConfig, got %v", tc.name, err)
				}
			})
		}
	})
}
