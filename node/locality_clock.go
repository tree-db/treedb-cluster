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
	"sync/atomic"
	"time"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	peerClockProbeMaxConcurrency = 8
	peerClockProbePerPeerTimeout = 1 * time.Second
	peerClockProbeRoundTimeout   = 3 * time.Second
	peerClockSampleTTL           = 30 * time.Second
)

type nodeClockResources struct {
	sourceName    string
	clock         *hlc.Clock
	closer        io.Closer
	offsetMonitor *hlc.OffsetMonitor
	clockFenced   *atomic.Bool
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

	clockFenced := &atomic.Bool{}
	monitor := hlc.NewOffsetMonitor(hlc.OffsetMonitorConfig{
		MaxOffset: maxOffset,
		OnSelfFence: func(time.Duration) {
			clockFenced.Store(true)
		},
	})

	return locality, &nodeClockResources{
		sourceName:    clockSourceName(src, mode),
		clock:         clk,
		closer:        closer,
		offsetMonitor: monitor,
		clockFenced:   clockFenced,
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

// isClockFencedFast checks the latched fence state on hot request and gateway
// paths via a single lock-free atomic load (populated synchronously by
// OffsetMonitor's OnSelfFence callback).
func (n *Node) isClockFencedFast() bool {
	return n != nil && n.clockFenced != nil && n.clockFenced.Load()
}

// isClockFenced evaluates health probes (/healthz, /v1/health, heartbeats),
// latching clockFenced if OffsetMonitor transitions into the fenced state.
func (n *Node) isClockFenced() bool {
	if n.isClockFencedFast() {
		return true
	}
	if n == nil || n.offsetMonitor == nil {
		return false
	}
	if n.offsetMonitor.CheckHealthy(time.Now()) != nil {
		if n.clockFenced != nil {
			n.clockFenced.Store(true)
		}
		return true
	}
	return false
}

func (n *Node) rejectClockFenced(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if n.isClockFencedFast() {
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

type peerClockSample struct {
	peerID     string
	offset     time.Duration
	rtt        time.Duration
	recordedAt time.Time
}

// collectPeerClockTargets merges static PeerHTTPAddrs and Control Plane nodes,
// deduplicating strictly by normalized endpoint URL so a physical peer listed
// in both discovery sources can never cast two votes.
// authoritative is true when the returned slice represents the complete current
// membership (i.e., either no Control Plane is configured or ListNodes succeeded).
func (n *Node) collectPeerClockTargets(ctx context.Context) (targets []peerClockTarget, authoritative bool) {
	selfURL := strings.TrimRight(strings.TrimSpace(n.AdvertiseHTTPURL()), "/")
	selfID := strings.TrimSpace(n.cfg.ControlPlaneNodeID)
	// Key strictly by normalized URL so one physical peer gets at most one vote.
	// Control Plane NodeIDs take precedence over synthetic static "peer-<id>" keys.
	byURL := make(map[string]string, 8)

	authoritative = true
	if n.cpClient != nil {
		listCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		nodes, err := n.cpClient.ListNodes(listCtx)
		cancel()
		if err != nil {
			authoritative = false
		} else {
			for _, nd := range nodes {
				if nd == nil || strings.TrimSpace(nd.NodeID) == "" || nd.NodeID == selfID {
					continue
				}
				if nd.Role == controlplane.NodeRoleSafekeeper {
					continue
				}
				u, uerr := normalizeHTTPURLWithDefaultScheme(nd.Addr, n.tls.scheme())
				if uerr != nil || u == "" || u == selfURL {
					continue
				}
				byURL[u] = nd.NodeID
			}
		}
	}

	n.routeMu.RLock()
	for id, rawURL := range n.peerHTTPAddrs {
		if id == n.cfg.NodeID {
			continue
		}
		u := strings.TrimRight(strings.TrimSpace(rawURL), "/")
		if u == "" || u == selfURL {
			continue
		}
		if _, exists := byURL[u]; !exists {
			byURL[u] = fmt.Sprintf("peer-%d", id)
		}
	}
	n.routeMu.RUnlock()

	if len(byURL) == 0 {
		return nil, authoritative
	}
	urls := make([]string, 0, len(byURL))
	for u := range byURL {
		urls = append(urls, u)
	}
	sort.Strings(urls)
	out := make([]peerClockTarget, 0, len(urls))
	for _, u := range urls {
		out = append(out, peerClockTarget{id: byURL[u], url: u})
	}
	return out, authoritative
}

func (n *Node) probePeerClockOnce(ctx context.Context, target peerClockTarget) (peerClockSample, bool) {
	if target.url == "" {
		return peerClockSample{}, false
	}
	probeCtx, cancel := context.WithTimeout(ctx, peerClockProbePerPeerTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, target.url+"/healthz", nil)
	if err != nil {
		return peerClockSample{}, false
	}
	client := n.forwardClient
	if client == nil {
		client = http.DefaultClient
	}
	t0 := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return peerClockSample{}, false
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
	t1 := time.Now()
	if readErr != nil || (resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusServiceUnavailable) {
		return peerClockSample{}, false
	}
	var payload struct {
		WallTimeNS int64 `json:"wall_time_ns"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.WallTimeNS <= 0 {
		return peerClockSample{}, false
	}
	rtt := t1.Sub(t0)
	if rtt < 0 {
		rtt = 0
	}
	localMid := t0.Add(rtt / 2)
	offset := localMid.Sub(time.Unix(0, payload.WallTimeNS))
	return peerClockSample{
		peerID:     target.id,
		offset:     offset,
		rtt:        rtt,
		recordedAt: t1,
	}, true
}

func (n *Node) runPeerClockProbeRound(ctx context.Context, cache map[string]peerClockSample) {
	targets, authoritative := n.collectPeerClockTargets(ctx)
	if authoritative {
		active := make(map[string]struct{}, len(targets))
		for _, tgt := range targets {
			active[tgt.id] = struct{}{}
		}
		for peerID := range cache {
			if _, keep := active[peerID]; !keep {
				delete(cache, peerID)
			}
		}
	}
	if len(targets) == 0 {
		return
	}

	// Probe peers concurrently with bounded parallelism under an overall round
	// deadline well below the 30s sample TTL so slow/unreachable peers cannot
	// age out early successful samples or trigger partial-round fencing.
	roundCtx, cancel := context.WithTimeout(ctx, peerClockProbeRoundTimeout)
	defer cancel()

	sem := make(chan struct{}, min(len(targets), peerClockProbeMaxConcurrency))
	var (
		wg           sync.WaitGroup
		mu           sync.Mutex
		roundSamples = make([]peerClockSample, 0, len(targets))
	)
	for _, tgt := range targets {
		if roundCtx.Err() != nil {
			break
		}
		select {
		case sem <- struct{}{}:
		case <-roundCtx.Done():
		}
		if roundCtx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(t peerClockTarget) {
			defer wg.Done()
			defer func() { <-sem }()
			if sample, ok := n.probePeerClockOnce(roundCtx, t); ok {
				mu.Lock()
				roundSamples = append(roundSamples, sample)
				mu.Unlock()
			}
		}(tgt)
	}
	wg.Wait()

	now := time.Now()
	for _, s := range roundSamples {
		cache[s.peerID] = s
	}
	// Prune expired entries from the monitor-local cache.
	for peerID, s := range cache {
		if now.Sub(s.recordedAt) > peerClockSampleTTL {
			delete(cache, peerID)
		}
	}
	if len(cache) == 0 {
		return
	}

	// Evaluate the full reconciled peer set atomically against a round-local
	// OffsetMonitor so partial rounds and removed peers never pollute the live
	// fence state. Only latch n.offsetMonitor + clockFenced when the full
	// reconciled round exceeds the majority-median threshold.
	maxOffset := n.cfg.ClockMaxOffset
	if maxOffset <= 0 {
		maxOffset = hlc.DefaultMaxOffset
	}
	roundMon := hlc.NewOffsetMonitor(hlc.OffsetMonitorConfig{
		MaxOffset: maxOffset,
	})
	for _, s := range cache {
		roundMon.RecordPeerSample(s.peerID, s.offset, s.rtt, s.recordedAt)
	}
	if roundMon.CheckHealthy(now) != nil {
		for _, s := range cache {
			n.offsetMonitor.RecordPeerSample(s.peerID, s.offset, s.rtt, s.recordedAt)
		}
		_ = n.offsetMonitor.CheckHealthy(now)
		if n.clockFenced != nil {
			n.clockFenced.Store(true)
		}
	}
}

func (n *Node) ensurePeerClockMonitorStarted() {
	if n == nil || n.offsetMonitor == nil || n.baseCtx == nil {
		return
	}
	n.routeMu.RLock()
	hasStaticPeers := len(n.peerHTTPAddrs) > 0
	n.routeMu.RUnlock()
	if !hasStaticPeers && n.cpClient == nil {
		return
	}

	n.peerClockMu.Lock()
	if n.peerClockStarted || n.isClosed() || n.baseCtx.Err() != nil {
		n.peerClockMu.Unlock()
		return
	}
	n.peerClockStarted = true
	n.bgWG.Add(1)
	n.peerClockMu.Unlock()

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

	go func() {
		defer n.bgWG.Done()
		cache := make(map[string]peerClockSample, 8)
		n.runPeerClockProbeRound(n.baseCtx, cache)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-n.baseCtx.Done():
				return
			case <-ticker.C:
				if n.isClockFencedFast() {
					return
				}
				n.runPeerClockProbeRound(n.baseCtx, cache)
			}
		}
	}()
}
