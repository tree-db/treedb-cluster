package node

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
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

func (n *Node) rejectClockFenced(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if n.isClockFenced() {
			writeAPIError(w, http.StatusServiceUnavailable, "clock_fenced", "node clock offset exceeded max_offset; node is self-fenced")
			return
		}
		next(w, r)
	}
}

type peerClockTarget struct {
	id  string
	url string
}

func (n *Node) collectPeerClockTargets(ctx context.Context) []peerClockTarget {
	selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
	selfID := strings.TrimSpace(n.cfg.ControlPlaneNodeID)
	seen := make(map[string]string, 8) // peerID -> url

	n.routeMu.RLock()
	for id, rawURL := range n.peerHTTPAddrs {
		if id == n.cfg.NodeID {
			continue
		}
		u := strings.TrimRight(strings.TrimSpace(rawURL), "/")
		if u == "" || u == selfURL {
			continue
		}
		seen[fmt.Sprintf("peer-%d", id)] = u
	}
	n.routeMu.RUnlock()

	if n.cpClient != nil {
		listCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		nodes, err := n.cpClient.ListNodes(listCtx)
		cancel()
		if err == nil {
			for _, nd := range nodes {
				if nd == nil || strings.TrimSpace(nd.NodeID) == "" || nd.NodeID == selfID {
					continue
				}
				u, uerr := normalizeHTTPURLWithDefaultScheme(nd.Addr, n.tls.scheme())
				if uerr != nil || u == "" || u == selfURL {
					continue
				}
				seen[nd.NodeID] = u
			}
		}
	}

	if len(seen) == 0 {
		return nil
	}
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]peerClockTarget, 0, len(ids))
	for _, id := range ids {
		out = append(out, peerClockTarget{id: id, url: seen[id]})
	}
	return out
}

func (n *Node) probePeerClockOnce(ctx context.Context, target peerClockTarget) {
	if n.offsetMonitor == nil || target.url == "" {
		return
	}
	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, target.url+"/healthz", nil)
	if err != nil {
		return
	}
	client := n.forwardClient
	if client == nil {
		client = http.DefaultClient
	}
	t0 := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
	t1 := time.Now()
	if readErr != nil || (resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusServiceUnavailable) {
		return
	}
	var payload struct {
		WallTimeNS int64 `json:"wall_time_ns"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.WallTimeNS <= 0 {
		return
	}
	rtt := t1.Sub(t0)
	if rtt < 0 {
		rtt = 0
	}
	localMid := t0.Add(rtt / 2)
	offset := localMid.Sub(time.Unix(0, payload.WallTimeNS))
	n.offsetMonitor.RecordPeerSample(target.id, offset, rtt, t1)
}

func (n *Node) startPeerClockMonitor() {
	if n == nil || n.offsetMonitor == nil {
		return
	}
	n.routeMu.RLock()
	hasStaticPeers := len(n.peerHTTPAddrs) > 0
	n.routeMu.RUnlock()
	if !hasStaticPeers && n.cpClient == nil {
		return
	}
	interval := n.cfg.HeartbeatInterval
	if interval <= 0 {
		interval = defaultHeartbeatInterval
	}
	if interval > 5*time.Second {
		interval = 5 * time.Second
	}
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}

	n.bgWG.Add(1)
	go func() {
		defer n.bgWG.Done()
		probeAll := func() {
			targets := n.collectPeerClockTargets(n.baseCtx)
			for _, tgt := range targets {
				if n.baseCtx.Err() != nil {
					return
				}
				n.probePeerClockOnce(n.baseCtx, tgt)
			}
			if len(targets) > 0 {
				_ = n.offsetMonitor.CheckHealthy(time.Now())
			}
		}
		probeAll()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-n.baseCtx.Done():
				return
			case <-ticker.C:
				probeAll()
			}
		}
	}()
}
