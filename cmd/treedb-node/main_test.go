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
