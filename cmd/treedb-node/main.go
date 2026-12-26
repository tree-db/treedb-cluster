// Command treedb-node runs a multi-mode TreeDB cluster daemon supporting:
//   - selfhosted (Mode A): embedded Safekeeper Raft + P2P snapshots, zero S3
//   - cloud-hot  (Mode B): remote treedb-safekeeper pool + S3-compatible snapshots
//   - cloud-cold (Mode C): serverless S3 CAS WAL + snapshots, zero Raft
//   - Control Plane mode (-controlplane-url): dynamic multi-partition compute
//     node with heartbeats, admin lifecycle endpoints, and Jepsen-compatible HTTP API.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	treedb "treedb.dev"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatalf("treedb-node: %v", err)
	}
}

func run(args []string) error {
	cfg, err := parseNodeConfig(args)
	if err != nil {
		return err
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	n, err := node.NewNode(sigCtx, cfg)
	if err != nil {
		return err
	}

	effectiveAZ := cfg.AZ
	if effectiveAZ == "" {
		effectiveAZ = n.Locality().Zone()
	}
	log.Printf("treedb-node listening mode=%s role=%s node_id=%s az=%s locality=%s clock_source=%s partition=%s epoch=%d http=%s native=%s pg=%s mongo=%s raft=%s p2p=%s",
		cfg.Mode, cfg.Role, n.ControlPlaneNodeID(), effectiveAZ, n.Locality().String(), n.ClockSourceName(), cfg.PartitionID, cfg.Epoch, n.HTTPAddr(), n.NativeAddr(), n.PGAddr(), n.MongoAddr(), n.RaftAddr(), n.P2PSnapshotURL())

	<-sigCtx.Done()
	log.Printf("treedb-node shutting down mode=%s node_id=%s partition=%s", cfg.Mode, n.ControlPlaneNodeID(), cfg.PartitionID)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := n.Close(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}

func parseNodeConfig(args []string) (node.NodeConfig, error) {
	fs := flag.NewFlagSet("treedb-node", flag.ContinueOnError)
	var (
		configPath          = fs.String("config", "", "path to optional JSON config file")
		modeFlag            = fs.String("mode", string(node.ModeSelfHosted), "deployment mode: selfhosted, cloud-hot, or cloud-cold")
		nodeIDFlag          = fs.String("node-id", "", "node ID (numeric ID for selfhosted, or control-plane string ID like node-1)")
		controlPlaneURL     = fs.String("controlplane-url", "", "Control Plane base HTTP URL for node registration & heartbeats")
		azFlag              = fs.String("az", "", "availability zone label registered with Control Plane")
		localityFlag        = fs.String("locality", "", "hierarchical failure-domain locality (e.g. region=us-east,zone=us-east-1a)")
		clockSourceFlag     = fs.String("clock-source", string(hlc.ClockSourceNTP), "physical clock source mode: ntp, auto, clockbound, or ptp")
		clockMaxOffsetFlag  = fs.Duration("clock-max-offset", hlc.DefaultMaxOffset, "maximum tolerated wall-clock skew bound across peers")
		ownerID             = fs.String("owner-id", "", "logical owner identifier (optional)")
		partition           = fs.String("partition", "p0", "partition identifier (optional when -controlplane-url is set)")
		epoch               = fs.Uint64("epoch", 1, "initial epoch number (>= 1)")
		roleFlag            = fs.String("role", "primary", "initial host role: primary, follower, or query-only")
		queryDatabase       = fs.String("query-database", "", "optional database/branch name for -role=query-only manifest lookup")
		queryMaxStaleness   = fs.Duration("query-max-staleness", 0, "optional manifest refresh interval for -role=query-only (0 disables auto-refresh)")
		queryPerRangePrefix = fs.Bool("query-per-range-prefix", false, "resolve -role=query-only manifests under per-range object prefixes")
		dataDir             = fs.String("data-dir", "", "local data directory")
		httpAddr            = fs.String("http-addr", "127.0.0.1:8080", "HTTP/JSON KV & admin listen address")
		httpListen          = fs.String("http-listen", "", "HTTP/JSON listen address (alias for -http-addr)")
		nativeAddr          = fs.String("native-addr", "", "optional TreeDB nativewire TCP listen address (disabled when empty)")
		pgAddr              = fs.String("pg-addr", "", "optional PostgreSQL v3 (pgwire) TCP listen address (disabled when empty)")
		mongoAddr           = fs.String("mongo-addr", "", "optional MongoDB wire (mongo_gateway) TCP listen address (disabled when empty)")
		peerHTTPAddrsFlag   = fs.String("peer-http-addrs", "", "optional comma-separated peer HTTP URLs (id=http://host:port,...) for static gateway forwarding")
		advertiseHTTPAddr   = fs.String("advertise-http-addr", "", "advertised HTTP base URL registered with Control Plane")
		heartbeatInterval   = fs.Duration("heartbeat-interval", 2*time.Second, "Control Plane heartbeat interval")
		capacityPartitions  = fs.Int("capacity-partitions", 0, "optional compute partition capacity bound (0 = unbounded)")
		raftAddr            = fs.String("raft-addr", "127.0.0.1:7400", "TCP Raft transport listen address (selfhosted)")
		p2pAddr             = fs.String("p2p-addr", "127.0.0.1:0", "P2P snapshot HTTP server listen address (selfhosted)")
		peersFlag           = fs.String("peers", "", "comma-separated Raft peers (id=host:port,...) for selfhosted")
		skAddrsFlag         = fs.String("safekeeper-addrs", "", "comma-separated Safekeeper HTTP URLs for cloud-hot")
		snapshotDir         = fs.String("snapshot-dir", "", "local snapshot directory (selfhosted P2P server or FS backend)")
		disableP2P          = fs.Bool("disable-p2p-snapshot", false, "disable local P2P snapshot server in selfhosted mode")
		p2pSnapshotURL      = fs.String("p2p-snapshot-url", "", "remote peer P2P snapshot URL for zero-S3 initial bootstrap")
		objstoreURI         = fs.String("objstore", "", "optional object-store URI (s3://..., r2://..., or file:///...); alias for -s3-* flags")
		s3Endpoint          = fs.String("s3-endpoint", "", "S3-compatible HTTP endpoint base URL (cloud-hot / cloud-cold)")
		s3Prefix            = fs.String("s3-prefix", "", "object-store key prefix (defaults to partitions/<partition>)")
		s3FSDir             = fs.String("s3-fs-dir", "", "local filesystem object-store directory alternative to --s3-endpoint")
		s3Region            = fs.String("s3-region", "", "AWS SigV4 signing region (optional)")
		s3AccessKey         = fs.String("s3-access-key", "", "AWS SigV4 access key ID (optional)")
		s3SecretKey         = fs.String("s3-secret-key", "", "AWS SigV4 secret access key (optional)")
		s3SessionToken      = fs.String("s3-session-token", "", "AWS SigV4 session token (optional)")
		pollInterval        = fs.Duration("poll-interval", 10*time.Millisecond, "follower background tail poll interval")
		tickInterval        = fs.Duration("tick-interval", 10*time.Millisecond, "Raft tick interval")
		electionTick        = fs.Int("election-tick", 10, "Raft election timeout in ticks")
		heartbeatTick       = fs.Int("heartbeat-tick", 1, "Raft heartbeat interval in ticks")
		disableWALSync      = fs.Bool("disable-wal-sync", false, "disable per-batch WAL fsync (testing only)")
		dbProfileFlag       = fs.String("db-profile", string(treedb.ProfileCommandWALRelaxed), "local TreeDB durability profile for fresh DB dirs: command_wal_relaxed, command_wal_durable, or no_wal_fast")
		tlsCertFile         = fs.String("tls-cert", "", "path to PEM-encoded TLS certificate for cluster mTLS 1.3")
		tlsKeyFile          = fs.String("tls-key", "", "path to PEM-encoded TLS private key for cluster mTLS 1.3")
		tlsCAFile           = fs.String("tls-ca", "", "path to PEM-encoded root CA bundle for verifying cluster peers/clients")
		tlsRequireClient    = fs.Bool("tls-require-client-cert", false, "require and verify client X.509 certificates on HTTP endpoints")
		tlsReloadInterval   = fs.Duration("tls-reload-interval", 5*time.Second, "background check interval for hot-reloading rotated TLS certificates on disk")
		asyncCRDTRegion     = fs.String("async-crdt-region", "", "optional local region ID enabling opt-in async active-active CRDT replication")
		asyncCRDTTable      = fs.String("async-crdt-table", "", "table name for opt-in async active-active CRDT replication (defaults to \"default\")")
		asyncCRDTPolicy     = fs.String("async-crdt-policy", "", "conflict policy for opt-in async active-active CRDT replication: LWW_ROW, LWW_FIELD, or CRDT")
		asyncCRDTPeers      = fs.String("async-crdt-peers", "", "comma-separated peer region URLs (region=http(s)://host:port,...) for async active-active CRDT replication")
		asyncCRDTRepairInt  = fs.Duration("async-crdt-repair-interval", 30*time.Second, "periodic Range Merkle anti-entropy repair interval for async CRDT replication (0 disables periodic timer)")
	)
	if err := fs.Parse(args); err != nil {
		return node.NodeConfig{}, err
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		setFlags[f.Name] = true
	})

	var cfg node.NodeConfig
	if *configPath != "" {
		if err := node.LoadJSONConfig(*configPath, &cfg); err != nil {
			return node.NodeConfig{}, err
		}
	}

	if setFlags["controlplane-url"] {
		cfg.ControlPlaneURL = *controlPlaneURL
	}
	if setFlags["az"] {
		cfg.AZ = *azFlag
	}
	if setFlags["locality"] {
		cfg.Locality = *localityFlag
	}
	if cfg.Locality != "" {
		parsedLoc, err := controlplane.ParseLocality(cfg.Locality)
		if err != nil {
			return node.NodeConfig{}, fmt.Errorf("%w: invalid locality %q: %w", virtuallog.ErrInvalidConfig, cfg.Locality, err)
		}
		cfg.Locality = parsedLoc.String()
	}
	if setFlags["clock-source"] {
		cfg.ClockSource = *clockSourceFlag
	} else if cfg.ClockSource == "" {
		cfg.ClockSource = *clockSourceFlag
	}
	clockMode, err := hlc.ParseClockSourceMode(cfg.ClockSource)
	if err != nil {
		return node.NodeConfig{}, fmt.Errorf("%w: %w", virtuallog.ErrInvalidConfig, err)
	}
	cfg.ClockSource = string(clockMode)
	if setFlags["clock-max-offset"] {
		cfg.ClockMaxOffset = *clockMaxOffsetFlag
	} else if cfg.ClockMaxOffset == 0 {
		cfg.ClockMaxOffset = *clockMaxOffsetFlag
	}
	if cfg.ClockMaxOffset < 0 {
		return node.NodeConfig{}, fmt.Errorf("%w: clock-max-offset (%s) must be >= 0", virtuallog.ErrInvalidConfig, cfg.ClockMaxOffset)
	}
	if cfg.ClockMaxOffset == 0 {
		cfg.ClockMaxOffset = hlc.DefaultMaxOffset
	}
	if setFlags["mode"] {
		m, err := node.ParseMode(*modeFlag)
		if err != nil {
			return node.NodeConfig{}, err
		}
		cfg.Mode = m
	} else if cfg.Mode == "" {
		if cfg.ControlPlaneURL != "" {
			cfg.Mode = node.ModeCloudHot
		} else {
			m, err := node.ParseMode(*modeFlag)
			if err != nil {
				return node.NodeConfig{}, err
			}
			cfg.Mode = m
		}
	}
	if setFlags["node-id"] {
		rawID := strings.TrimSpace(*nodeIDFlag)
		cfg.ControlPlaneNodeID = rawID
		if rawID != "" {
			cfg.NodeID = node.ParseRaftNodeID(rawID)
		}
	}
	if setFlags["owner-id"] {
		cfg.OwnerID = *ownerID
	}
	if setFlags["partition"] {
		cfg.PartitionID = *partition
	} else if cfg.PartitionID == "" && cfg.ControlPlaneURL == "" {
		cfg.PartitionID = *partition
	}
	if setFlags["epoch"] || cfg.Epoch == 0 {
		cfg.Epoch = *epoch
	}
	if setFlags["role"] || cfg.Role == "" {
		r, err := node.ParseRole(*roleFlag)
		if err != nil {
			return node.NodeConfig{}, err
		}
		cfg.Role = r
	}
	if setFlags["query-database"] {
		cfg.QueryDatabase = *queryDatabase
	}
	if setFlags["query-max-staleness"] {
		cfg.QueryMaxStaleness = *queryMaxStaleness
	}
	if cfg.QueryMaxStaleness < 0 {
		return node.NodeConfig{}, fmt.Errorf("%w: query-max-staleness (%s) must be >= 0", virtuallog.ErrInvalidConfig, cfg.QueryMaxStaleness)
	}
	if setFlags["query-per-range-prefix"] {
		cfg.QueryPerRangePrefix = *queryPerRangePrefix
	}
	if setFlags["data-dir"] || cfg.DataDir == "" {
		cfg.DataDir = *dataDir
	}
	if setFlags["http-listen"] {
		cfg.HTTPAddr = *httpListen
	} else if setFlags["http-addr"] || cfg.HTTPAddr == "" {
		cfg.HTTPAddr = *httpAddr
	}
	if setFlags["native-addr"] {
		cfg.NativeAddr = *nativeAddr
	}
	if setFlags["pg-addr"] {
		cfg.PGAddr = *pgAddr
	}
	if setFlags["mongo-addr"] {
		cfg.MongoAddr = *mongoAddr
	}
	if setFlags["peer-http-addrs"] {
		peerHTTP, err := node.ParsePeersFlag(*peerHTTPAddrsFlag)
		if err != nil {
			return node.NodeConfig{}, err
		}
		cfg.PeerHTTPAddrs = peerHTTP
	}
	if setFlags["advertise-http-addr"] {
		cfg.AdvertiseHTTPAddr = *advertiseHTTPAddr
	}
	if setFlags["heartbeat-interval"] || cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = *heartbeatInterval
	}
	if setFlags["capacity-partitions"] {
		cfg.CapacityPartitions = *capacityPartitions
	}
	if setFlags["raft-addr"] || cfg.RaftAddr == "" {
		cfg.RaftAddr = *raftAddr
	}
	if setFlags["p2p-addr"] || cfg.P2PAddr == "" {
		cfg.P2PAddr = *p2pAddr
	}
	if setFlags["peers"] {
		peers, err := node.ParsePeersFlag(*peersFlag)
		if err != nil {
			return node.NodeConfig{}, err
		}
		cfg.Peers = peers
	}
	if setFlags["safekeeper-addrs"] {
		cfg.SafekeeperAddrs = node.ParseCSVStrings(*skAddrsFlag)
	}
	if setFlags["snapshot-dir"] {
		cfg.SnapshotDir = *snapshotDir
	}
	if setFlags["disable-p2p-snapshot"] {
		cfg.DisableP2PSnapshot = *disableP2P
	}
	if setFlags["p2p-snapshot-url"] {
		cfg.P2PSnapshotURL = *p2pSnapshotURL
	}
	if setFlags["s3-endpoint"] {
		cfg.S3.Endpoint = *s3Endpoint
	}
	if setFlags["s3-prefix"] {
		cfg.S3.Prefix = *s3Prefix
	}
	if setFlags["s3-fs-dir"] {
		cfg.S3.FSDir = *s3FSDir
	}
	if setFlags["s3-region"] {
		cfg.S3.Region = *s3Region
	}
	if setFlags["s3-access-key"] {
		cfg.S3.AccessKeyID = *s3AccessKey
	}
	if setFlags["s3-secret-key"] {
		cfg.S3.SecretAccessKey = *s3SecretKey
	}
	if setFlags["s3-session-token"] {
		cfg.S3.SessionToken = *s3SessionToken
	}
	if setFlags["objstore"] {
		if err := node.ApplyObjStoreURI(&cfg.S3, *objstoreURI, setFlags); err != nil {
			return node.NodeConfig{}, err
		}
	}
	if setFlags["poll-interval"] || cfg.PollInterval == 0 {
		cfg.PollInterval = *pollInterval
	}
	if setFlags["tick-interval"] || cfg.TickInterval == 0 {
		cfg.TickInterval = *tickInterval
	}
	if setFlags["election-tick"] || cfg.ElectionTick == 0 {
		cfg.ElectionTick = *electionTick
	}
	if setFlags["heartbeat-tick"] || cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = *heartbeatTick
	}
	if setFlags["disable-wal-sync"] {
		cfg.DisableWALSync = *disableWALSync
	}
	if setFlags["db-profile"] {
		prof, err := node.ParseDBProfile(*dbProfileFlag)
		if err != nil {
			return node.NodeConfig{}, err
		}
		cfg.DBProfile = string(prof)
	} else if cfg.DBProfile == "" {
		cfg.DBProfile = *dbProfileFlag
	}
	if setFlags["tls-cert"] {
		cfg.TLS.CertFile = *tlsCertFile
	}
	if setFlags["tls-key"] {
		cfg.TLS.KeyFile = *tlsKeyFile
	}
	if setFlags["tls-ca"] {
		cfg.TLS.CAFile = *tlsCAFile
	}
	if setFlags["tls-require-client-cert"] {
		cfg.TLS.RequireClientCert = *tlsRequireClient
	}
	if setFlags["tls-reload-interval"] {
		cfg.TLS.ReloadCheckInterval = *tlsReloadInterval
	}
	if setFlags["async-crdt-region"] {
		cfg.AsyncCRDT.Region = *asyncCRDTRegion
	}
	if setFlags["async-crdt-table"] {
		cfg.AsyncCRDT.Table = *asyncCRDTTable
	}
	if setFlags["async-crdt-policy"] {
		cfg.AsyncCRDT.Policy = *asyncCRDTPolicy
	}
	if setFlags["async-crdt-peers"] {
		defaultScheme := "http"
		if cfg.TLS.Enabled() {
			defaultScheme = "https"
		}
		peers, err := node.ParseAsyncCRDTPeers(*asyncCRDTPeers, defaultScheme)
		if err != nil {
			return node.NodeConfig{}, err
		}
		cfg.AsyncCRDT.Peers = peers
	}
	if setFlags["async-crdt-repair-interval"] {
		d := *asyncCRDTRepairInt
		if d < 0 {
			return node.NodeConfig{}, fmt.Errorf("%w: -async-crdt-repair-interval (%s) must be >= 0", virtuallog.ErrInvalidConfig, d)
		}
		cfg.AsyncCRDT.RepairInterval = &d
	}
	if strings.TrimSpace(cfg.AsyncCRDT.Region) == "" &&
		(strings.TrimSpace(cfg.AsyncCRDT.Table) != "" ||
			strings.TrimSpace(cfg.AsyncCRDT.Policy) != "" ||
			len(cfg.AsyncCRDT.Peers) > 0 ||
			cfg.AsyncCRDT.RepairInterval != nil) {
		return node.NodeConfig{}, fmt.Errorf("%w: -async-crdt-region is required when other -async-crdt-* flags are set", virtuallog.ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.QueryDatabase) != "" && cfg.QueryPerRangePrefix {
		return node.NodeConfig{}, fmt.Errorf("%w: -query-database cannot be combined with -query-per-range-prefix", virtuallog.ErrInvalidConfig)
	}

	return cfg, nil
}
