package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	indexus "github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/adapter/http/monitoring"
	"github.com/indexus/go-indexus-core/internal/adapter/http/p2p"
	"github.com/indexus/go-indexus-core/internal/adapter/observability/logging"
	"github.com/indexus/go-indexus-core/internal/adapter/peer"

	"github.com/indexus/go-indexus-core/internal/auth"
)

const asciiArt = `

██╗███╗   ██╗██████╗ ███████╗██╗  ██╗██╗   ██╗███████╗
██║████╗  ██║██╔══██╗██╔════╝╚██╗██╔╝██║   ██║██╔════╝
██║██╔██╗ ██║██║  ██║█████╗   ╚███╔╝ ██║   ██║███████╗
██║██║╚██╗██║██║  ██║██╔══╝   ██╔██╗ ██║   ██║╚════██║
██║██║ ╚████║██████╔╝███████╗██╔╝ ██╗╚██████╔╝███████║
╚═╝╚═╝  ╚═══╝╚═════╝ ╚══════╝╚═╝  ╚═╝ ╚═════╝ ╚══════╝

`

const appName = "Indexus"

var (
	version = "dev"
	commit  = "none"
)

const (
	jobInterval     = 10 * time.Second
	cacheExpiration = 5 * time.Minute

	shutdownTimeout = 15 * time.Second
)

type Config struct {
	ColdCompaction    bool
	Cold              indexus.CausalCompactionConfig
	MoveFrom          string
	CreateCluster     bool
	ClusterID         string
	TopologyEndpoints string
	TopologyVoters    string
	RaftBind          string
	ClusterCapacity   int64
	Name              string
	Bootstraps        []indexus.Contact
	MonitoringPort    int
	P2pPort           int
	Storage           string
	TLSDir            string
	Advertise         []string

	IssuerURL     string
	NetworkID     string
	NetworkPubKey string
	NodeKeyPath   string
	CertPath      string
	RequireAuth   bool

	Delegation int
	Autoscale  indexus.AutoscaleConfig
}

func main() {
	logging.Setup("node")
	indexus.CapHeapToHost()

	config, err := parseFlags()
	if err != nil {
		slog.Error("invalid configuration", "err", err)
		os.Exit(2)
	}

	banner(config)

	if err := run(config); err != nil {
		slog.Error("node stopped on error", "err", err)
		os.Exit(1)
	}

	slog.Info("node stopped")
}

func parseFlags() (Config, error) {
	name, err := indexus.BASE64.RandomName()
	if err != nil {
		return Config{}, fmt.Errorf("generate node name: %w", err)
	}

	var config Config
	flag.BoolVar(&config.ColdCompaction, "coldCompaction", false, "Enable bounded quiet pair compaction in the causal runtime")
	flag.DurationVar(&config.Cold.QuietFor, "coldQuiet", 2*time.Minute, "No client writes before a cold trial")
	flag.DurationVar(&config.Cold.Interval, "coldInterval", 5*time.Second, "Minimum time between cold trials")
	flag.DurationVar(&config.Cold.Timeout, "coldTimeout", 90*time.Second, "One cold execution attempt; durable work resumes after timeout")
	flag.IntVar(&config.Cold.MaxMovedRows, "coldMaxMovedRows", 4096, "Maximum live rows moved by a cold pair fold")
	flag.IntVar(&config.Cold.MaxCombinedRows, "coldMaxCombinedRows", 8192, "Maximum combined live rows at the survivor when pinning")
	flag.Int64Var(&config.Cold.MaxMovedBytes, "coldMaxMovedBytes", 32<<20, "Maximum source encoded bytes admitted to a cold trial")
	flag.StringVar(&config.Name, "name", name, "Node name, a base64 identifier")
	flag.IntVar(&config.MonitoringPort, "monitoringPort", 19000, "Port of the monitoring service")
	flag.IntVar(&config.P2pPort, "p2pPort", 21000, "Port of the peer-to-peer service")
	flag.StringVar(&config.Storage, "storage", ".data/backup", "Durable storage prefix")
	flag.StringVar(&config.TLSDir, "sslStorage", "", "Directory holding server.crt and server.key")
	flag.StringVar(&config.IssuerURL, "issuer", "", "Issuer base URL, for example http://127.0.0.1:22000")
	flag.StringVar(&config.NetworkID, "network", "indexus-aws", "Network id")
	flag.StringVar(&config.NetworkPubKey, "networkPub", "", "Network issuer public key, base64; fetched from the issuer if empty")
	flag.StringVar(&config.NodeKeyPath, "nodeKey", "", "Path to the node ed25519 private key")
	flag.StringVar(&config.CertPath, "cert", "", "Path to the cached node certificate")
	flag.BoolVar(&config.RequireAuth, "requireAuth", false, "Require node certificates and client tokens")
	flag.IntVar(&config.Delegation, "delegation", indexus.DelegationSize(), "Items a zone holds before it is owned")

	bootstrap := flag.String("bootstrap", "", "Bootstrap peers, as ip|port,ip|port")
	advertise := flag.String("advertise", "", "Comma-separated IPs to advertise, defaults to 127.0.0.1")
	showVersion := flag.Bool("version", false, "Print the version and exit")

	autoscale := &config.Autoscale
	flag.BoolVar(&autoscale.Enabled, "autoscale", false, "Let this node request peers from the provisioner")
	flag.StringVar(&autoscale.Role, "autoscaleRole", envOr("INDEXUS_ROLE", "bootstrap"), "bootstrap or spawned")
	flag.DurationVar(&autoscale.Window, "scaleWindow", time.Minute, "Sliding window used to count inserts")
	flag.Int64Var(&autoscale.DownThreshold, "scaleDownThreshold", 100, "Scale down when inserts in the window stay below this")
	flag.DurationVar(&autoscale.DownHold, "scaleDownHold", 15*time.Minute, "How long the scale-down condition must hold")
	flag.DurationVar(&autoscale.Cooldown, "scaleCooldown", 15*time.Second, "Quiet period after a scale-up")
	flag.IntVar(&autoscale.QueueAbsThreshold, "queuePressure", 50000, "Pending work that blocks scale-down (not a scale-up trigger)")
	flag.DurationVar(&autoscale.PressureHold, "pressureHold", 30*time.Second, "How long a resource signal must last before asking for a node")

	flag.BoolVar(&config.CreateCluster, "createCluster", false, "Create a new causal cluster genesis; only for the initial node")
	flag.StringVar(&config.MoveFrom, "moveFrom", "", "Explicitly receive this vnode from its current host endpoint")
	flag.StringVar(&config.ClusterID, "cluster", envOr("INDEXUS_CLUSTER", "indexus"), "Durable cluster identity")
	flag.StringVar(&config.TopologyEndpoints, "topology", envOr("INDEXUS_TOPOLOGY", ""), "Comma-separated authority HTTP endpoints; defaults to bootstrap peers")
	flag.StringVar(&config.TopologyVoters, "topologyVoters", envOr("INDEXUS_TOPOLOGY_VOTERS", ""), "Retired quorum option; refused by causal runtime")
	flag.StringVar(&config.RaftBind, "raftBind", envOr("INDEXUS_RAFT_BIND", ""), "Retired quorum listener; refused by causal runtime")
	flag.Int64Var(&config.ClusterCapacity, "dataCapacity", 1<<40, "Maximum encoded data bytes including records, history, retry receipts and staging")

	flag.Parse()

	if *showVersion {
		fmt.Printf("%s %s\n", appName, versionString())
		os.Exit(0)
	}

	explicitName := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "name" {
			explicitName = true
		}
	})

	config.Bootstraps, err = parseBootstraps(*bootstrap)
	if err != nil {
		return Config{}, err
	}

	config.Advertise = []string{"127.0.0.1"}
	if *advertise != "" {
		config.Advertise = strings.Split(*advertise, ",")
	}

	config.IssuerURL = strings.TrimRight(config.IssuerURL, "/")
	config.Autoscale.IssuerURL = config.IssuerURL

	if config.Delegation <= 0 {
		return Config{}, fmt.Errorf("delegation must be positive, got %d", config.Delegation)
	}
	if config.RequireAuth && config.NetworkPubKey == "" && config.IssuerURL == "" {
		return Config{}, errors.New("requireAuth needs -networkPub or -issuer")
	}

	config.Name = stickyNodeName(config)

	if !explicitName && os.Getenv("INDEXUS_PREFER_NEAR") != "" {
		if cert, ok := readCert(config.CertPath); !ok || cert.NodeID == "" {
			if near, err := nameNearEnv(); err == nil && near != "" {
				config.Name = near
			}
		}
	}

	return config, nil
}

func nameNearEnv() (string, error) {
	raw := os.Getenv("INDEXUS_PREFER_NEAR")
	if raw == "" {
		return "", nil
	}
	// Load-split already emits a full node ID steered away from peers. Re-rolling
	// RandomNameNear(keepBits=20) drifts back onto the requester and yields
	// stuck joiners (0 zones, client_ready=false).
	if _, err := indexus.BASE64.Decode(raw); err == nil && len(raw) == indexus.BASE64.IDLength() {
		return raw, nil
	}
	target, err := indexus.BASE64.Decode(raw)
	if err != nil {
		return "", err
	}
	return indexus.BASE64.RandomNameNear(target, 20)
}

func parseBootstraps(raw string) ([]indexus.Contact, error) {
	contacts := make([]indexus.Contact, 0)
	if raw == "" {
		return contacts, nil
	}

	for _, entry := range strings.Split(raw, ",") {
		ip, rawPort, found := strings.Cut(entry, "|")
		if !found {
			return nil, fmt.Errorf("bootstrap %q: expected ip|port", entry)
		}
		port, err := strconv.Atoi(rawPort)
		if err != nil {
			return nil, fmt.Errorf("bootstrap %q: %w", entry, err)
		}
		name, err := indexus.BASE64.RandomName()
		if err != nil {
			return nil, err
		}
		contacts = append(contacts, peer.NewContact(name, map[string]any{ip: nil}, port))
	}

	return contacts, nil
}

func banner(config Config) {
	fmt.Print(asciiArt)
	fmt.Printf("%s %s\n\n", appName, versionString())

	slog.Info("starting node",
		"name", config.Name,
		"monitoring_port", config.MonitoringPort,
		"p2p_port", config.P2pPort,
		"bootstraps", strings.Join(hostsOf(config.Bootstraps), ","),
		"advertise", strings.Join(config.Advertise, ","),
		"storage", config.Storage,
		"delegation", config.Delegation,
		"issuer", config.IssuerURL,
		"require_auth", config.RequireAuth,
	)

	if config.Autoscale.Enabled {
		slog.Info("autoscale enabled",
			"role", config.Autoscale.Role,
			"queue_pressure", config.Autoscale.QueueAbsThreshold,
			"pressure_hold", config.Autoscale.PressureHold,
			"cooldown", config.Autoscale.Cooldown,
			"down_threshold", config.Autoscale.DownThreshold,
			"window", config.Autoscale.Window,
			"down_hold", config.Autoscale.DownHold,
		)
	}
}

func run(config Config) error {
	settings, err := indexus.NewSettings(config.Name, config.P2pPort, jobInterval, config.Delegation)
	if err != nil {
		return fmt.Errorf("settings: %w", err)
	}
	settings.SetAdvertise(config.Advertise...)

	node, err := indexus.NewNode(settings, peer.NewContact, config.Bootstraps)
	if err != nil {
		return fmt.Errorf("node: %w", err)
	}

	verifier, cert, err := setupAuth(config, node)
	if err != nil {
		return fmt.Errorf("authentication: %w", err)
	}
	if cert != nil {
		node.SetCert(cert)
	}
	if config.Autoscale.Enabled {
		node.EnableAutoscale(config.Autoscale)
	}

	monitoringServer := monitoring.NewHttpHandler(config.TLSDir, node, versionString())
	monitoringListener, err := net.Listen("tcp", fmt.Sprintf(":%d", config.MonitoringPort))
	if err != nil {
		return fmt.Errorf("monitoring listener: %w", err)
	}

	p2pServer := p2p.NewHttpHandler(config.TLSDir, node, peer.NewContact)
	p2pServer.Verifier = verifier
	p2pServer.RequireAuth = config.RequireAuth
	p2pServer.SelfCert = cert
	p2pListener, err := net.Listen("tcp", fmt.Sprintf(":%d", config.P2pPort))
	if err != nil {
		return fmt.Errorf("p2p listener: %w", err)
	}

	clusterBoot, err := configureCluster(config, node, p2pServer, verifier, cert)
	if err != nil {
		return fmt.Errorf("configure cluster: %w", err)
	}
	defer clusterBoot.Close()

	jobs := indexus.NewWorker(node)

	failed := make(chan error, 1)
	watch := func(component string, err error) {
		if err == nil || errors.Is(err, http.ErrServerClosed) {
			return
		}
		select {
		case failed <- fmt.Errorf("%s: %w", component, err):
		default:
		}
	}

	guard, stopGuard := context.WithCancel(context.Background())
	defer stopGuard()
	go node.GuardMemory(guard)

	go func() { watch("p2p", p2pServer.Serve(p2pListener)) }()
	if clusterBoot != nil {
		startup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		err := clusterBoot.Start(startup, node)
		cancel()
		if err != nil {
			_ = p2pServer.Shutdown(context.Background())
			_ = monitoringServer.Shutdown(context.Background())
			return fmt.Errorf("start durable cluster: %w", err)
		}
	}
	go func() { watch("monitoring", monitoringServer.Serve(monitoringListener)) }()
	go func() { watch("jobs", jobs.Start()) }()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)

	var runErr error
	select {
	case runErr = <-failed:
	case sig := <-signals:
		slog.Info("shutting down; durable vnode state will resume on restart", "signal", sig.String())
	}

	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := p2pServer.Shutdown(ctx); err != nil {
		slog.Warn("p2p shutdown", "err", err)
	}
	if err := monitoringServer.Shutdown(ctx); err != nil {
		slog.Warn("monitoring shutdown", "err", err)
	}
	jobs.Close()

	return runErr
}

func setupAuth(config Config, node *indexus.Node) (*auth.Verifier, *auth.NodeCert, error) {
	if !config.RequireAuth && config.IssuerURL == "" {
		return nil, nil, nil
	}

	networkPub := config.NetworkPubKey
	if networkPub == "" {
		fetched, err := fetchNetworkPub(config.IssuerURL)
		if err != nil {
			return nil, nil, fmt.Errorf("fetch network public key: %w", err)
		}
		networkPub = fetched
	}
	networkKey, err := auth.ParsePublicKeyBase64(networkPub)
	if err != nil {
		return nil, nil, fmt.Errorf("network public key: %w", err)
	}

	keyPath := config.NodeKeyPath
	if keyPath == "" {
		keyPath = fmt.Sprintf(".keys/node-%s.ed25519", config.Name)
	}
	keyPair, err := auth.LoadOrCreateKeyPair(keyPath)
	if err != nil {
		return nil, nil, fmt.Errorf("node key: %w", err)
	}

	cert, err := loadOrIssueCert(config, node, auth.PublicKeyBase64(keyPair.Public))
	if err != nil {
		return nil, nil, fmt.Errorf("node certificate: %w", err)
	}

	if config.IssuerURL != "" {
		token, err := issueServiceToken(config.IssuerURL, node.Name())
		if err != nil {
			slog.Warn("no service token, peer forwarding will be rejected on an auth-gated mesh", "err", err)
		} else {
			peer.OutboundBearer = token
			os.Setenv("INDEXUS_BEARER", token)
		}
	}

	return auth.NewVerifier(config.NetworkID, networkKey), cert, nil
}

func fetchNetworkPub(issuerURL string) (string, error) {
	resp, err := http.Get(issuerURL + "/v1/network/pubkey")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	var body struct {
		PublicKey string `json:"public_key"`
		NetworkID string `json:"network_id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return "", err
	}
	if body.PublicKey == "" {
		return "", errors.New("issuer returned no public key")
	}
	return body.PublicKey, nil
}

func loadOrIssueCert(config Config, node *indexus.Node, nodePub string) (*auth.NodeCert, error) {
	if cert, ok := readCert(config.CertPath); ok && cert.Signature != "" {
		return cert, nil
	}
	if config.IssuerURL == "" {
		return nil, errors.New("no certificate file and no issuer URL")
	}

	payload, err := json.Marshal(map[string]any{
		"node_id": node.Name(),
		"pub_key": nodePub,
		"ip":      node.IP(),
		"port":    node.Port(),
	})
	if err != nil {
		return nil, err
	}

	resp, err := http.Post(config.IssuerURL+"/v1/issue/node", "application/json", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("issuer status %d: %s", resp.StatusCode, string(raw))
	}

	var body struct {
		Cert *auth.NodeCert `json:"cert"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, err
	}
	if body.Cert == nil {
		return nil, errors.New("issuer returned an empty certificate")
	}

	if config.CertPath != "" {
		if err := writeCert(config.CertPath, body.Cert); err != nil {
			slog.Warn("certificate not cached, the next restart will get a new identity", "path", config.CertPath, "err", err)
		}
	}

	return body.Cert, nil
}

func issueServiceToken(issuerURL, nodeID string) (string, error) {
	payload, err := json.Marshal(map[string]any{
		"client_id": "node-service:" + nodeID,
		"scopes":    []string{"read", "write"},
	})
	if err != nil {
		return "", err
	}

	resp, err := http.Post(issuerURL+"/v1/issue/token", "application/json", bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("issuer status %d: %s", resp.StatusCode, string(raw))
	}

	var body struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return "", err
	}
	return body.Token, nil
}

func stickyNodeName(config Config) string {
	if cert, ok := readCert(config.CertPath); ok && cert.NodeID != "" {
		return cert.NodeID
	}
	return config.Name
}

func readCert(path string) (*auth.NodeCert, bool) {
	if path == "" {
		return nil, false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, false
	}
	var cert auth.NodeCert
	if err := json.Unmarshal(raw, &cert); err != nil {
		return nil, false
	}
	return &cert, true
}

func writeCert(path string, cert *auth.NodeCert) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(cert, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o600)
}

func versionString() string {
	return fmt.Sprintf("%s (%s, %s)", version, commit, runtime.Version())
}

func hostsOf(contacts []indexus.Contact) []string {
	hosts := make([]string, 0, len(contacts))
	for _, contact := range contacts {
		for ip := range contact.IPs() {
			hosts = append(hosts, fmt.Sprintf("%s:%d", ip, contact.Port()))
		}
	}
	return hosts
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
