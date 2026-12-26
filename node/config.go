// Package node wires TreeDB's VirtualLog/Loglet durability layer, TCP Raft
// transport, P2P/object-store snapshot backends, and HTTP/JSON APIs into
// runnable cluster daemons across all three deployment modes (selfhosted,
// cloud-hot, and cloud-cold).
package node

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	treedb "treedb.dev"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

// Mode selects the cluster deployment topology for a TreeDB Node.
type Mode string

const (
	// ModeSelfHosted runs an embedded local Safekeeper Raft member
	// (DiskWALStore + TCPTransport) alongside a local P2PSnapshotServer with
	// zero S3 or external object-store dependency.
	ModeSelfHosted Mode = "selfhosted"

	// ModeCloudHot separates stateless compute from a standalone 3-AZ
	// treedb-safekeeper Raft WAL pool over HTTP/JSON and stores snapshots in
	// an S3-compatible HTTP or filesystem object store.
	ModeCloudHot Mode = "cloud-hot"

	// ModeCloudCold runs serverless directly over conditional object-store CAS
	// (loglet/s3cas) with zero Raft nodes.
	ModeCloudCold Mode = "cloud-cold"

	// RoleQueryOnly configures a stateless S3/R2 OLAP & vector read-offload
	// worker that joins zero Raft quorums, writes zero SharedDB WALs, and
	// requires --objstore / S3Config (strictly opt-in).
	RoleQueryOnly virtuallog.Role = "query-only"
)

// ErrObjStoreRequired is returned fail-closed when an opt-in cloud fabric
// feature (such as --role=query-only or S3 zero-copy branching/PITR) is
// invoked without --objstore / S3Config configured.
var ErrObjStoreRequired = fmt.Errorf("%w: object store (--objstore or s3 config) is required", virtuallog.ErrInvalidConfig)

const (
	defaultReadHeaderTimeout      = 10 * time.Second
	defaultMaxBodyBytes           = 8 << 20  // 8 MiB max KV PUT body on Node (fits single base64 JSON append + 16 MiB TCP Raft frame)
	defaultSafekeeperMaxBodyBytes = 24 << 20 // 24 MiB max HTTP append body on SafekeeperServer (comfortably above base64-encoded 8 MiB payload)
	defaultMaxReadResponseBytes   = 16 << 20 // 16 MiB server-side page cap for Safekeeper /read responses
	defaultTickInterval           = 10 * time.Millisecond
	defaultElectionTick           = 10
	defaultHeartbeatTick          = 1
	defaultPollInterval           = 10 * time.Millisecond
	defaultHeartbeatInterval      = 2 * time.Second
	defaultAdminMaxBodyBytes      = 1 << 20 // 1 MiB max admin HTTP JSON body
	maxPartitionIDPathBytes       = 256
)

// ParseRaftNodeID maps a control-plane or CLI node identifier string to a
// deterministic non-zero 63-bit uint64 Raft node ID.
//   - Pure positive decimal integers ("1", "42") parse directly.
//   - Any non-numeric identifier ("sk-east-1", "sk-west-1", "node-1") is hashed
//     over its full string via FNV-1a masked to 63 bits (clamped non-zero) so
//     distinct names with matching numeric suffixes never collide.
func ParseRaftNodeID(raw string) uint64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	if u, err := strconv.ParseUint(s, 10, 64); err == nil && u > 0 {
		return u
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	v := h.Sum64() & ((1 << 63) - 1)
	if v == 0 {
		return 1
	}
	return v
}

// NormalizeHTTPURL ensures raw is a clean http(s) base URL without trailing
// slashes, prepending "http://" when no scheme is supplied.
func NormalizeHTTPURL(raw string) (string, error) {
	return normalizeHTTPURLWithDefaultScheme(raw, "http")
}

func normalizeHTTPURLWithDefaultScheme(raw, defaultScheme string) (string, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return "", nil
	}
	if !strings.Contains(trimmed, "://") {
		if defaultScheme == "" {
			defaultScheme = "http"
		}
		trimmed = defaultScheme + "://" + trimmed
	}
	if err := validateHTTPBaseURL(trimmed); err != nil {
		return "", err
	}
	return trimmed, nil
}

// ParseMode parses a case-insensitive deployment mode string.
func ParseMode(raw string) (Mode, error) {
	switch Mode(strings.ToLower(strings.TrimSpace(raw))) {
	case ModeSelfHosted:
		return ModeSelfHosted, nil
	case ModeCloudHot:
		return ModeCloudHot, nil
	case ModeCloudCold:
		return ModeCloudCold, nil
	default:
		return "", fmt.Errorf("%w: unsupported mode %q (want selfhosted, cloud-hot, or cloud-cold)", virtuallog.ErrInvalidConfig, raw)
	}
}

// ParseRole parses a case-insensitive PartitionHost / node role string.
func ParseRole(raw string) (virtuallog.Role, error) {
	switch virtuallog.Role(strings.ToLower(strings.TrimSpace(raw))) {
	case "", virtuallog.RolePrimary:
		return virtuallog.RolePrimary, nil
	case virtuallog.RoleFollower:
		return virtuallog.RoleFollower, nil
	case RoleQueryOnly:
		return RoleQueryOnly, nil
	default:
		return "", fmt.Errorf("%w: unsupported role %q (want primary, follower, or query-only)", virtuallog.ErrInvalidConfig, raw)
	}
}

// ParseDBProfile parses a canonical public TreeDB durability profile string
// (command_wal_relaxed, command_wal_durable, or no_wal_fast). Empty input
// defaults to treedb.ProfileCommandWALRelaxed. Deprecated aliases and
// bench_unsafe are rejected with virtuallog.ErrInvalidConfig.
func ParseDBProfile(raw string) (treedb.Profile, error) {
	prof, ok := treedb.ParsePublicProfile(raw, treedb.ProfileCommandWALRelaxed)
	if !ok {
		return "", fmt.Errorf("%w: unsupported db_profile %q (want command_wal_relaxed, command_wal_durable, or no_wal_fast)", virtuallog.ErrInvalidConfig, raw)
	}
	return prof, nil
}

// ValidatePartitionID enforces strict path- and URL-safe partition identifiers
// so partition names can safely be mapped to <data-dir>/wal/<partition>/e<epoch>
// and /v1/safekeeper/{partition}/{epoch}/... without path traversal risks.
func ValidatePartitionID(partition string) error {
	if partition == "" {
		return fmt.Errorf("%w: partition_id is empty", virtuallog.ErrInvalidConfig)
	}
	if strings.TrimSpace(partition) != partition {
		return fmt.Errorf("%w: partition_id %q must not have leading or trailing whitespace", virtuallog.ErrInvalidConfig, partition)
	}
	if len(partition) > maxPartitionIDPathBytes || len(partition) > replication.MaxPartitionIDBytes {
		return fmt.Errorf("%w: partition_id length %d exceeds limit %d", virtuallog.ErrInvalidConfig, len(partition), maxPartitionIDPathBytes)
	}
	if !utf8.ValidString(partition) {
		return fmt.Errorf("%w: partition_id is not valid UTF-8", virtuallog.ErrInvalidConfig)
	}
	if partition == "." || partition == ".." || strings.Contains(partition, "..") {
		return fmt.Errorf("%w: partition_id %q must not contain path traversal segments", virtuallog.ErrInvalidConfig, partition)
	}
	if strings.ContainsAny(partition, "/\\") {
		return fmt.Errorf("%w: partition_id %q must not contain path separators", virtuallog.ErrInvalidConfig, partition)
	}
	for i := 0; i < len(partition); i++ {
		if partition[i] < 0x20 || partition[i] == 0x7f {
			return fmt.Errorf("%w: partition_id %q must not contain control characters", virtuallog.ErrInvalidConfig, partition)
		}
	}
	return nil
}

// S3Config configures the S3-compatible HTTP or local filesystem object store
// used by ModeCloudHot (snapshots) and ModeCloudCold (WAL + snapshots).
type S3Config struct {
	Endpoint        string `json:"endpoint,omitempty"`
	Prefix          string `json:"prefix,omitempty"`
	FSDir           string `json:"fs_dir,omitempty"`
	AccessKeyID     string `json:"access_key_id,omitempty"`
	SecretAccessKey string `json:"secret_access_key,omitempty"`
	SessionToken    string `json:"session_token,omitempty"`
	Region          string `json:"region,omitempty"`
	Service         string `json:"service,omitempty"`
}

// TLSConfig configures optional cluster-wide TLS 1.3 / mTLS and zero-downtime
// certificate hot-reloading across Raft TCPTransport, P2P snapshots, and HTTP
// channels. Leaving all fields empty preserves plaintext loopback defaults.
type TLSConfig struct {
	CertFile            string        `json:"cert_file,omitempty"`
	KeyFile             string        `json:"key_file,omitempty"`
	CAFile              string        `json:"ca_file,omitempty"`
	RequireClientCert   bool          `json:"require_client_cert,omitempty"`
	ServerName          string        `json:"server_name,omitempty"`
	ReloadCheckInterval time.Duration `json:"reload_check_interval,omitempty"`
}

// Enabled reports whether any TLS parameter is configured.
func (c TLSConfig) Enabled() bool {
	return c.toTLSConfig().Enabled()
}

func (c TLSConfig) toTLSConfig() tlsconfig.Config {
	return tlsconfig.Config{
		CertFile:            c.CertFile,
		KeyFile:             c.KeyFile,
		CAFile:              c.CAFile,
		RequireClientCert:   c.RequireClientCert,
		ServerName:          c.ServerName,
		ReloadCheckInterval: c.ReloadCheckInterval,
	}
}

func (c TLSConfig) validateServer() error {
	if !c.Enabled() {
		return nil
	}
	if err := c.toTLSConfig().Validate(); err != nil {
		return fmt.Errorf("%w: %v", virtuallog.ErrInvalidConfig, err)
	}
	if strings.TrimSpace(c.CertFile) == "" || strings.TrimSpace(c.KeyFile) == "" {
		return fmt.Errorf("%w: TLS requires both tls.cert_file and tls.key_file on server daemons", virtuallog.ErrInvalidConfig)
	}
	return nil
}

// SafekeeperServerConfig configures a standalone disaggregated Safekeeper Raft
// WAL daemon (cmd/treedb-safekeeper) for Mode B cloud-hot pools.
type SafekeeperServerConfig struct {
	NodeID               uint64            `json:"node_id"`
	ControlPlaneURL      string            `json:"controlplane_url,omitempty"`
	ControlPlaneNodeID   string            `json:"controlplane_node_id,omitempty"`
	AZ                   string            `json:"az,omitempty"`
	HTTPAddr             string            `json:"http_addr"`
	RaftAddr             string            `json:"raft_addr"`
	AdvertiseRaftAddr    string            `json:"advertise_raft_addr,omitempty"`
	AdminAddr            string            `json:"admin_addr,omitempty"`
	AdvertiseAdminAddr   string            `json:"advertise_admin_addr,omitempty"`
	AdminBearerToken     string            `json:"admin_bearer_token,omitempty"`
	DataDir              string            `json:"data_dir"`
	Peers                map[uint64]string `json:"peers"`
	NodeIDs              []uint64          `json:"node_ids,omitempty"`
	Join                 bool              `json:"join,omitempty"`
	HeartbeatInterval    time.Duration     `json:"heartbeat_interval,omitempty"`
	TickInterval         time.Duration     `json:"tick_interval,omitempty"`
	ElectionTick         int               `json:"election_tick,omitempty"`
	HeartbeatTick        int               `json:"heartbeat_tick,omitempty"`
	DisableWALSync       bool              `json:"disable_wal_sync,omitempty"`
	ReadHeaderTimeout    time.Duration     `json:"read_header_timeout,omitempty"`
	MaxBodyBytes         int64             `json:"max_body_bytes,omitempty"`
	MaxReadResponseBytes int               `json:"max_read_response_bytes,omitempty"`
	TLS                  TLSConfig         `json:"tls,omitempty"`
}

// Validate checks cfg and fills in safe defaults on a returned copy.
func (cfg SafekeeperServerConfig) withDefaultsAndValidate() (SafekeeperServerConfig, error) {
	out := cfg
	if err := out.TLS.validateServer(); err != nil {
		return SafekeeperServerConfig{}, err
	}
	defaultScheme := "http"
	if out.TLS.Enabled() {
		defaultScheme = "https"
	}
	out.ControlPlaneNodeID = strings.TrimSpace(out.ControlPlaneNodeID)
	if out.NodeID == 0 && out.ControlPlaneNodeID != "" {
		out.NodeID = ParseRaftNodeID(out.ControlPlaneNodeID)
	}
	if out.NodeID == 0 {
		return SafekeeperServerConfig{}, fmt.Errorf("%w: safekeeper node_id must be >= 1", virtuallog.ErrInvalidConfig)
	}
	if out.ControlPlaneNodeID == "" {
		out.ControlPlaneNodeID = strconv.FormatUint(out.NodeID, 10)
	}
	if strings.TrimSpace(out.ControlPlaneURL) != "" {
		u, err := normalizeHTTPURLWithDefaultScheme(out.ControlPlaneURL, defaultScheme)
		if err != nil {
			return SafekeeperServerConfig{}, fmt.Errorf("%w: invalid controlplane_url: %v", virtuallog.ErrInvalidConfig, err)
		}
		out.ControlPlaneURL = u
	}
	out.AZ = strings.TrimSpace(out.AZ)
	if out.ControlPlaneURL != "" && out.AZ == "" {
		out.AZ = "az-1"
	}
	if out.HeartbeatInterval <= 0 {
		out.HeartbeatInterval = defaultHeartbeatInterval
	}
	out.AdvertiseRaftAddr = strings.TrimSpace(out.AdvertiseRaftAddr)
	out.AdminAddr = strings.TrimSpace(out.AdminAddr)
	out.AdminBearerToken = strings.TrimSpace(out.AdminBearerToken)
	if strings.TrimSpace(out.AdvertiseAdminAddr) != "" {
		u, err := normalizeHTTPURLWithDefaultScheme(out.AdvertiseAdminAddr, defaultScheme)
		if err != nil {
			return SafekeeperServerConfig{}, fmt.Errorf("%w: invalid advertise_admin_addr: %v", virtuallog.ErrInvalidConfig, err)
		}
		out.AdvertiseAdminAddr = u
	}
	if strings.TrimSpace(out.DataDir) == "" {
		return SafekeeperServerConfig{}, fmt.Errorf("%w: safekeeper data_dir is empty", virtuallog.ErrInvalidConfig)
	}
	out.DataDir = filepath.Clean(out.DataDir)
	if strings.TrimSpace(out.HTTPAddr) == "" {
		out.HTTPAddr = "127.0.0.1:0"
	}
	if strings.TrimSpace(out.RaftAddr) == "" {
		out.RaftAddr = "127.0.0.1:0"
	}
	if out.TickInterval <= 0 {
		out.TickInterval = defaultTickInterval
	}
	if out.ElectionTick <= 0 {
		out.ElectionTick = defaultElectionTick
	}
	if out.HeartbeatTick <= 0 {
		out.HeartbeatTick = defaultHeartbeatTick
	}
	if out.HeartbeatTick >= out.ElectionTick {
		return SafekeeperServerConfig{}, fmt.Errorf("%w: heartbeat_tick (%d) must be < election_tick (%d)", virtuallog.ErrInvalidConfig, out.HeartbeatTick, out.ElectionTick)
	}
	if out.ReadHeaderTimeout <= 0 {
		out.ReadHeaderTimeout = defaultReadHeaderTimeout
	}
	if out.MaxBodyBytes <= 0 {
		out.MaxBodyBytes = defaultSafekeeperMaxBodyBytes
	}
	if out.MaxReadResponseBytes <= 0 {
		out.MaxReadResponseBytes = defaultMaxReadResponseBytes
	}

	peersCopy := make(map[uint64]string, len(out.Peers))
	for id, addr := range out.Peers {
		if id == 0 {
			return SafekeeperServerConfig{}, fmt.Errorf("%w: peer node ID must be >= 1", virtuallog.ErrInvalidConfig)
		}
		trimmed := strings.TrimSpace(addr)
		if trimmed == "" {
			return SafekeeperServerConfig{}, fmt.Errorf("%w: peer %d has empty address", virtuallog.ErrInvalidConfig, id)
		}
		peersCopy[id] = trimmed
	}
	out.Peers = peersCopy

	nodeIDs, err := resolveNodeIDs(out.NodeID, out.Peers, out.NodeIDs)
	if err != nil {
		return SafekeeperServerConfig{}, err
	}
	out.NodeIDs = nodeIDs
	return out, nil
}

// NodeConfig configures a unified TreeDB cluster node daemon (cmd/treedb-node)
// supporting ModeSelfHosted, ModeCloudHot, and ModeCloudCold.
type NodeConfig struct {
	Mode                Mode              `json:"mode"`
	NodeID              uint64            `json:"node_id,omitempty"`
	ControlPlaneURL     string            `json:"controlplane_url,omitempty"`
	ControlPlaneNodeID  string            `json:"controlplane_node_id,omitempty"`
	AZ                  string            `json:"az,omitempty"`
	Locality            string            `json:"locality,omitempty"`
	ClockSource         string            `json:"clock_source,omitempty"`
	ClockMaxOffset      time.Duration     `json:"clock_max_offset,omitempty"`
	AdvertiseHTTPAddr   string            `json:"advertise_http_addr,omitempty"`
	HeartbeatInterval   time.Duration     `json:"heartbeat_interval,omitempty"`
	CapacityPartitions  int               `json:"capacity_partitions,omitempty"`
	OwnerID             string            `json:"owner_id,omitempty"`
	PartitionID         string            `json:"partition_id"`
	Epoch               uint64            `json:"epoch"`
	Role                virtuallog.Role   `json:"role,omitempty"`
	QueryDatabase       string            `json:"query_database,omitempty"`
	QueryMaxStaleness   time.Duration     `json:"query_max_staleness,omitempty"`
	QueryPerRangePrefix bool              `json:"query_per_range_prefix,omitempty"`
	DataDir             string            `json:"data_dir"`
	HTTPAddr            string            `json:"http_addr,omitempty"`
	NativeAddr          string            `json:"native_addr,omitempty"`
	PGAddr              string            `json:"pg_addr,omitempty"`
	MongoAddr           string            `json:"mongo_addr,omitempty"`
	RaftAddr            string            `json:"raft_addr,omitempty"`
	P2PAddr             string            `json:"p2p_addr,omitempty"`
	Peers               map[uint64]string `json:"peers,omitempty"`
	PeerHTTPAddrs       map[uint64]string `json:"peer_http_addrs,omitempty"`
	NodeIDs             []uint64          `json:"node_ids,omitempty"`
	SafekeeperAddrs     []string          `json:"safekeeper_addrs,omitempty"`
	SnapshotDir         string            `json:"snapshot_dir,omitempty"`
	DisableP2PSnapshot  bool              `json:"disable_p2p_snapshot,omitempty"`
	P2PSnapshotURL      string            `json:"p2p_snapshot_url,omitempty"`
	S3                  S3Config          `json:"s3,omitempty"`
	PollInterval        time.Duration     `json:"poll_interval,omitempty"`
	TickInterval        time.Duration     `json:"tick_interval,omitempty"`
	ElectionTick        int               `json:"election_tick,omitempty"`
	HeartbeatTick       int               `json:"heartbeat_tick,omitempty"`
	DisableWALSync      bool              `json:"disable_wal_sync,omitempty"`
	DBProfile           string            `json:"db_profile,omitempty"`
	ReadHeaderTimeout   time.Duration     `json:"read_header_timeout,omitempty"`
	MaxBodyBytes        int64             `json:"max_body_bytes,omitempty"`
	TLS                 TLSConfig         `json:"tls,omitempty"`
	AsyncCRDT           AsyncCRDTConfig   `json:"async_crdt,omitempty"`
}

func (cfg NodeConfig) isDynamicControlPlane() bool {
	return strings.TrimSpace(cfg.ControlPlaneURL) != "" && strings.TrimSpace(cfg.PartitionID) == ""
}

func (cfg NodeConfig) withDefaultsAndValidate() (NodeConfig, error) {
	out := cfg
	if err := out.TLS.validateServer(); err != nil {
		return NodeConfig{}, err
	}
	defaultScheme := "http"
	if out.TLS.Enabled() {
		defaultScheme = "https"
	}
	if strings.TrimSpace(out.ControlPlaneURL) != "" {
		u, err := normalizeHTTPURLWithDefaultScheme(out.ControlPlaneURL, defaultScheme)
		if err != nil {
			return NodeConfig{}, fmt.Errorf("%w: invalid controlplane_url: %v", virtuallog.ErrInvalidConfig, err)
		}
		out.ControlPlaneURL = u
	}
	out.ControlPlaneNodeID = strings.TrimSpace(out.ControlPlaneNodeID)
	if out.ControlPlaneURL != "" && out.ControlPlaneNodeID == "" {
		return NodeConfig{}, fmt.Errorf("%w: controlplane_node_id (-node-id) is required when controlplane_url is set", virtuallog.ErrInvalidConfig)
	}
	out.AZ = strings.TrimSpace(out.AZ)
	if out.Locality != "" {
		parsedLoc, err := controlplane.ParseLocality(out.Locality)
		if err != nil {
			return NodeConfig{}, fmt.Errorf("%w: invalid locality %q: %w", virtuallog.ErrInvalidConfig, out.Locality, err)
		}
		out.Locality = parsedLoc.String()
		if out.AZ == "" {
			if zone := parsedLoc.Zone(); zone != "" {
				out.AZ = zone
			}
		}
	}
	if out.ControlPlaneURL != "" && out.AZ == "" {
		out.AZ = "az-1"
	}
	clockMode, err := hlc.ParseClockSourceMode(out.ClockSource)
	if err != nil {
		return NodeConfig{}, fmt.Errorf("%w: %w", virtuallog.ErrInvalidConfig, err)
	}
	out.ClockSource = string(clockMode)
	if out.ClockMaxOffset < 0 {
		return NodeConfig{}, fmt.Errorf("%w: clock_max_offset (%s) must be >= 0", virtuallog.ErrInvalidConfig, out.ClockMaxOffset)
	}
	if out.ClockMaxOffset == 0 {
		out.ClockMaxOffset = hlc.DefaultMaxOffset
	}
	if out.HeartbeatInterval <= 0 {
		out.HeartbeatInterval = defaultHeartbeatInterval
	}
	if strings.TrimSpace(out.AdvertiseHTTPAddr) != "" {
		u, err := normalizeHTTPURLWithDefaultScheme(out.AdvertiseHTTPAddr, defaultScheme)
		if err != nil {
			return NodeConfig{}, fmt.Errorf("%w: invalid advertise_http_addr: %v", virtuallog.ErrInvalidConfig, err)
		}
		out.AdvertiseHTTPAddr = u
	}
	if out.Mode == "" {
		if out.ControlPlaneURL != "" {
			out.Mode = ModeCloudHot
		} else {
			out.Mode = ModeSelfHosted
		}
	}
	mode, err := ParseMode(string(out.Mode))
	if err != nil {
		return NodeConfig{}, err
	}
	out.Mode = mode

	dynamicCP := out.isDynamicControlPlane()
	if !dynamicCP {
		if err := ValidatePartitionID(out.PartitionID); err != nil {
			return NodeConfig{}, err
		}
	}
	if out.Epoch == 0 {
		out.Epoch = 1
	}
	role, err := ParseRole(string(out.Role))
	if err != nil {
		return NodeConfig{}, err
	}
	out.Role = role
	out.QueryDatabase = strings.TrimSpace(out.QueryDatabase)
	if out.QueryMaxStaleness < 0 {
		return NodeConfig{}, fmt.Errorf("%w: query_max_staleness (%s) must be >= 0", virtuallog.ErrInvalidConfig, out.QueryMaxStaleness)
	}

	dbProfile, err := ParseDBProfile(out.DBProfile)
	if err != nil {
		return NodeConfig{}, err
	}
	out.DBProfile = string(dbProfile)

	if strings.TrimSpace(out.DataDir) == "" {
		return NodeConfig{}, fmt.Errorf("%w: data_dir is empty", virtuallog.ErrInvalidConfig)
	}
	out.DataDir = filepath.Clean(out.DataDir)

	if strings.TrimSpace(out.HTTPAddr) == "" {
		out.HTTPAddr = "127.0.0.1:0"
	}
	out.NativeAddr = strings.TrimSpace(out.NativeAddr)
	out.PGAddr = strings.TrimSpace(out.PGAddr)
	out.MongoAddr = strings.TrimSpace(out.MongoAddr)
	if len(out.PeerHTTPAddrs) > 0 {
		peerHTTP := make(map[uint64]string, len(out.PeerHTTPAddrs))
		for id, addr := range out.PeerHTTPAddrs {
			if id == 0 {
				return NodeConfig{}, fmt.Errorf("%w: peer_http_addrs node ID must be >= 1", virtuallog.ErrInvalidConfig)
			}
			u, err := normalizeHTTPURLWithDefaultScheme(addr, defaultScheme)
			if err != nil || u == "" {
				return NodeConfig{}, fmt.Errorf("%w: invalid peer_http_addrs[%d] %q: %v", virtuallog.ErrInvalidConfig, id, addr, err)
			}
			peerHTTP[id] = u
		}
		out.PeerHTTPAddrs = peerHTTP
	}
	if out.PollInterval <= 0 {
		out.PollInterval = defaultPollInterval
	}
	if out.TickInterval <= 0 {
		out.TickInterval = defaultTickInterval
	}
	if out.ElectionTick <= 0 {
		out.ElectionTick = defaultElectionTick
	}
	if out.HeartbeatTick <= 0 {
		out.HeartbeatTick = defaultHeartbeatTick
	}
	if out.HeartbeatTick >= out.ElectionTick {
		return NodeConfig{}, fmt.Errorf("%w: heartbeat_tick (%d) must be < election_tick (%d)", virtuallog.ErrInvalidConfig, out.HeartbeatTick, out.ElectionTick)
	}
	if out.ReadHeaderTimeout <= 0 {
		out.ReadHeaderTimeout = defaultReadHeaderTimeout
	}
	if out.MaxBodyBytes <= 0 {
		out.MaxBodyBytes = defaultMaxBodyBytes
	}

	out.OwnerID = strings.TrimSpace(out.OwnerID)
	if out.OwnerID == "" {
		switch {
		case out.ControlPlaneNodeID != "":
			out.OwnerID = out.ControlPlaneNodeID
		case out.NodeID > 0:
			out.OwnerID = fmt.Sprintf("node-%d", out.NodeID)
		default:
			out.OwnerID = fmt.Sprintf("%s-%s", out.Mode, out.PartitionID)
		}
	}
	if out.ControlPlaneNodeID == "" {
		out.ControlPlaneNodeID = out.OwnerID
	}
	if out.NodeID == 0 && out.ControlPlaneNodeID != "" {
		out.NodeID = ParseRaftNodeID(out.ControlPlaneNodeID)
	}

	if !dynamicCP {
		out.S3.Prefix = normalizeObjstorePrefix(out.S3.Prefix, out.PartitionID)
	} else {
		out.S3.Prefix = strings.Trim(strings.ReplaceAll(strings.TrimSpace(out.S3.Prefix), "\\", "/"), "/")
	}

	normAsyncCRDT, err := normalizeAsyncCRDTConfig(out.AsyncCRDT, defaultScheme)
	if err != nil {
		return NodeConfig{}, err
	}
	out.AsyncCRDT = normAsyncCRDT
	if out.Role == RoleQueryOnly && out.AsyncCRDT.Region != "" {
		return NodeConfig{}, fmt.Errorf("%w: async_crdt cannot be enabled on -role=query-only nodes", virtuallog.ErrInvalidConfig)
	}

	if out.Role == RoleQueryOnly {
		// Stateless --role=query-only workers strictly require --objstore /
		// S3Config and never join Raft quorums or require Safekeeper/Peer flags.
		if err := validateObjectStoreConfig(&out); err != nil {
			return NodeConfig{}, err
		}
		return out, nil
	}

	if dynamicCP {
		// Dynamic control-plane-managed compute node: validate optional object
		// store config if provided, and allow mounting both Hot and Cold
		// partitions on demand via /v1/admin/mount.
		if strings.TrimSpace(out.S3.Endpoint) != "" || strings.TrimSpace(out.S3.FSDir) != "" || strings.TrimSpace(out.SnapshotDir) != "" {
			if err := validateObjectStoreConfig(&out); err != nil {
				return NodeConfig{}, err
			}
		}
		return out, nil
	}

	switch out.Mode {
	case ModeSelfHosted:
		if out.NodeID == 0 {
			return NodeConfig{}, fmt.Errorf("%w: selfhosted mode requires node_id >= 1", virtuallog.ErrInvalidConfig)
		}
		if strings.TrimSpace(out.RaftAddr) == "" {
			out.RaftAddr = "127.0.0.1:0"
		}
		if strings.TrimSpace(out.P2PAddr) == "" {
			out.P2PAddr = "127.0.0.1:0"
		}
		peersCopy := make(map[uint64]string, len(out.Peers))
		for id, addr := range out.Peers {
			if id == 0 {
				return NodeConfig{}, fmt.Errorf("%w: peer node ID must be >= 1", virtuallog.ErrInvalidConfig)
			}
			trimmed := strings.TrimSpace(addr)
			if trimmed == "" {
				return NodeConfig{}, fmt.Errorf("%w: peer %d has empty address", virtuallog.ErrInvalidConfig, id)
			}
			peersCopy[id] = trimmed
		}
		out.Peers = peersCopy
		nodeIDs, err := resolveNodeIDs(out.NodeID, out.Peers, out.NodeIDs)
		if err != nil {
			return NodeConfig{}, err
		}
		out.NodeIDs = nodeIDs
		if !out.DisableP2PSnapshot && strings.TrimSpace(out.SnapshotDir) == "" {
			out.SnapshotDir = filepath.Join(out.DataDir, "snapshots")
		}
		if strings.TrimSpace(out.SnapshotDir) != "" {
			out.SnapshotDir = filepath.Clean(out.SnapshotDir)
		}
		if strings.TrimSpace(out.P2PSnapshotURL) != "" {
			if err := validateHTTPBaseURL(out.P2PSnapshotURL); err != nil {
				return NodeConfig{}, fmt.Errorf("%w: invalid p2p_snapshot_url: %v", virtuallog.ErrInvalidConfig, err)
			}
			out.P2PSnapshotURL = strings.TrimRight(strings.TrimSpace(out.P2PSnapshotURL), "/")
		}
		if strings.TrimSpace(out.S3.Endpoint) != "" {
			trimmedEP := strings.TrimRight(strings.TrimSpace(out.S3.Endpoint), "/")
			if err := validateHTTPBaseURL(trimmedEP); err != nil {
				return NodeConfig{}, fmt.Errorf("%w: invalid s3.endpoint: %v", virtuallog.ErrInvalidConfig, err)
			}
			out.S3.Endpoint = trimmedEP
		}
		if strings.TrimSpace(out.S3.FSDir) != "" {
			out.S3.FSDir = filepath.Clean(strings.TrimSpace(out.S3.FSDir))
		}

	case ModeCloudHot:
		addrs, err := normalizeHTTPURLList(out.SafekeeperAddrs)
		if err != nil {
			return NodeConfig{}, err
		}
		if len(addrs) == 0 {
			return NodeConfig{}, fmt.Errorf("%w: cloud-hot mode requires at least one safekeeper address", virtuallog.ErrInvalidConfig)
		}
		out.SafekeeperAddrs = addrs
		if err := validateObjectStoreConfig(&out); err != nil {
			return NodeConfig{}, err
		}

	case ModeCloudCold:
		if err := validateObjectStoreConfig(&out); err != nil {
			return NodeConfig{}, err
		}
	}

	return out, nil
}

func validateObjectStoreConfig(cfg *NodeConfig) error {
	cfg.S3.Endpoint = strings.TrimRight(strings.TrimSpace(cfg.S3.Endpoint), "/")
	cfg.S3.FSDir = strings.TrimSpace(cfg.S3.FSDir)
	if cfg.S3.FSDir == "" && strings.TrimSpace(cfg.SnapshotDir) != "" && cfg.S3.Endpoint == "" {
		cfg.S3.FSDir = strings.TrimSpace(cfg.SnapshotDir)
	}
	if cfg.S3.Endpoint != "" {
		if err := validateHTTPBaseURL(cfg.S3.Endpoint); err != nil {
			return fmt.Errorf("%w: invalid s3.endpoint: %v", virtuallog.ErrInvalidConfig, err)
		}
		return nil
	}
	if cfg.S3.FSDir != "" {
		cfg.S3.FSDir = filepath.Clean(cfg.S3.FSDir)
		return nil
	}
	if cfg.Role == RoleQueryOnly {
		return fmt.Errorf("%w: --role=query-only requires --objstore, s3.endpoint, or s3.fs_dir", ErrObjStoreRequired)
	}
	return fmt.Errorf("%w: %s mode requires s3.endpoint or s3.fs_dir", virtuallog.ErrInvalidConfig, cfg.Mode)
}

func normalizeObjstorePrefix(prefix, partitionID string) string {
	trimmed := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	if trimmed == "" {
		return path.Join("partitions", partitionID)
	}
	return trimmed
}

func resolveNodeIDs(localNodeID uint64, peers map[uint64]string, explicit []uint64) ([]uint64, error) {
	seen := make(map[uint64]struct{})
	var ids []uint64
	if len(explicit) > 0 {
		for _, id := range explicit {
			if id == 0 {
				return nil, fmt.Errorf("%w: node_id in node_ids must be >= 1", virtuallog.ErrInvalidConfig)
			}
			if _, dup := seen[id]; dup {
				return nil, fmt.Errorf("%w: duplicate node_id %d in node_ids", virtuallog.ErrInvalidConfig, id)
			}
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
		if _, ok := seen[localNodeID]; !ok {
			return nil, fmt.Errorf("%w: local node_id %d missing from node_ids", virtuallog.ErrInvalidConfig, localNodeID)
		}
		return ids, nil
	}

	seen[localNodeID] = struct{}{}
	ids = append(ids, localNodeID)
	for id := range peers {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func validateHTTPBaseURL(raw string) error {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return errors.New("empty URL")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("expected http(s) URL with host, got %q", raw)
	}
	if u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || strings.ContainsAny(trimmed, "?#") {
		return fmt.Errorf("base URL %q must not contain query or fragment", raw)
	}
	return nil
}

func normalizeHTTPURLList(addrs []string) ([]string, error) {
	out := make([]string, 0, len(addrs))
	seen := make(map[string]struct{}, len(addrs))
	for _, raw := range addrs {
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		if trimmed == "" {
			continue
		}
		if err := validateHTTPBaseURL(trimmed); err != nil {
			return nil, fmt.Errorf("%w: invalid URL %q: %v", virtuallog.ErrInvalidConfig, raw, err)
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out, nil
}

// ParsePeersFlag parses a comma-separated peer map of the form
// "1=127.0.0.1:7401,2=127.0.0.1:7402,3=127.0.0.1:7403".
func ParsePeersFlag(raw string) (map[uint64]string, error) {
	peers := make(map[uint64]string)
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return peers, nil
	}
	for _, item := range strings.Split(trimmed, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, "=", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("%w: invalid peer entry %q (want id=host:port)", virtuallog.ErrInvalidConfig, item)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(parts[0]), 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("%w: invalid peer node id %q", virtuallog.ErrInvalidConfig, parts[0])
		}
		addr := strings.TrimSpace(parts[1])
		if addr == "" {
			return nil, fmt.Errorf("%w: empty address for peer %d", virtuallog.ErrInvalidConfig, id)
		}
		peers[id] = addr
	}
	return peers, nil
}

// ParseCSVStrings splits a comma-separated list into trimmed non-empty strings.
func ParseCSVStrings(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	var out []string
	for _, item := range strings.Split(trimmed, ",") {
		s := strings.TrimSpace(item)
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

// LoadJSONConfig reads a JSON configuration file into dst.
func LoadJSONConfig(filePath string, dst any) error {
	raw, err := os.ReadFile(filePath)
	if err != nil {
		return fmt.Errorf("read config %q: %w", filePath, err)
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("decode config %q: %w", filePath, err)
	}
	return nil
}
