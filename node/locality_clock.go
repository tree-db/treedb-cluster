package node

import (
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

type nodeClockResources struct {
	sourceName    string
	clock         *hlc.Clock
	closer        io.Closer
	offsetMonitor *hlc.OffsetMonitor
	closeOnce     sync.Once
	closeErr      error
}

func (r *nodeClockResources) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		if r.closer != nil {
			r.closeErr = r.closer.Close()
		}
	})
	return r.closeErr
}

func initNodeLocalityAndClock(cfg NodeConfig) (controlplane.Locality, *nodeClockResources, error) {
	var locality controlplane.Locality
	if cfg.Locality != "" {
		parsed, err := controlplane.ParseLocality(cfg.Locality)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: invalid locality %q: %w", virtuallog.ErrInvalidConfig, cfg.Locality, err)
		}
		locality = parsed
	}

	mode, err := hlc.ParseClockSourceMode(cfg.ClockSource)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", virtuallog.ErrInvalidConfig, err)
	}

	maxOffset := cfg.ClockMaxOffset
	if maxOffset < 0 {
		return nil, nil, fmt.Errorf("%w: clock_max_offset (%s) must be >= 0", virtuallog.ErrInvalidConfig, maxOffset)
	}
	if maxOffset == 0 {
		maxOffset = hlc.DefaultMaxOffset
	}

	src, closer, err := hlc.OpenClockSource(hlc.SelectClockSourceConfig{
		Mode:              mode,
		FallbackMaxOffset: maxOffset,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("node: open clock source %q: %w", mode, err)
	}

	clk, err := hlc.NewClock(hlc.Config{
		Source:    src,
		MaxOffset: maxOffset,
	})
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, nil, fmt.Errorf("node: init hlc clock: %w", err)
	}

	monitor := hlc.NewOffsetMonitor(hlc.OffsetMonitorConfig{
		MaxOffset: maxOffset,
	})

	return locality, &nodeClockResources{
		sourceName:    clockSourceName(src, mode),
		clock:         clk,
		closer:        closer,
		offsetMonitor: monitor,
	}, nil
}

func clockSourceName(src hlc.ClockSource, mode hlc.ClockSourceMode) string {
	switch src.(type) {
	case *hlc.ClockBoundSource:
		return string(hlc.ClockSourceClockBound)
	case *hlc.LinuxAdjtimexSource:
		return string(hlc.ClockSourcePTP)
	case *hlc.SystemClockSource:
		return string(hlc.ClockSourceNTP)
	default:
		if mode != "" {
			return string(mode)
		}
		return string(hlc.ClockSourceNTP)
	}
}

// Clock returns the node's Hybrid Logical Clock.
func (n *Node) Clock() *hlc.Clock {
	if n == nil {
		return nil
	}
	return n.clock
}

// ClockSourceName returns the active resolved physical clock source name
// ("ntp", "ptp", or "clockbound").
func (n *Node) ClockSourceName() string {
	if n == nil {
		return ""
	}
	return n.clockSourceName
}

// OffsetMonitor returns the node's peer clock-offset self-fencing monitor.
func (n *Node) OffsetMonitor() *hlc.OffsetMonitor {
	if n == nil {
		return nil
	}
	return n.offsetMonitor
}

// Locality returns a copy of the node's parsed hierarchical failure-domain
// locality tiers.
func (n *Node) Locality() controlplane.Locality {
	if n == nil {
		return nil
	}
	return n.locality.Clone()
}

func (n *Node) isClockFenced() bool {
	if n == nil || n.offsetMonitor == nil {
		return false
	}
	if n.offsetMonitor.IsFenced() {
		return true
	}
	return n.offsetMonitor.CheckHealthy(time.Now()) != nil
}
