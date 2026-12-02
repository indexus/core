// provisioner runs process orchestration separately from the identity issuer.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/adapter/provisioner"
	"github.com/indexus/go-indexus-core/internal/auth"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		slog.Error("provisioner", "err", err)
		os.Exit(1)
	}
}
func run() error {
	bootCPU := flag.Float64("bootCPUTarget", 0, "Opt-in forecast CPU percentage for machine boots")
	reliefByLoad := flag.Bool("reliefByLoad", false, "Judge the relief of a split by CPU rather than items (RELIEF-LOAD-1)")
	bootPerWaiter := flag.Bool("bootPerWaiter", false, "Boot a machine for each source lane left waiting for a receiver (BOOT-WAIT-1)")
	spareMachines := flag.Int("spareMachines", 0, "Empty machines kept booted ahead of the requests (SPARE-1)")
	controlMachine := flag.String("controlMachine", "", "Host of the control plane: it receives no vnode and sheds its own first (CTRL-HOST-1)")
	apiCooldown := flag.Duration("apiCooldown", 2*time.Second, "Pause between two launches fleet-wide; 0 lets every request be placed at once (placements are batched)")
	hostRelief := flag.Float64("hostReliefTarget", 0, "CPU percentage a hot machine sheds back to, preparing the receivers its excess needs at once (HOST-RELIEF-2); 0 keeps one relief per machine at a time")
	addr := flag.String("addr", "127.0.0.1:22010", "Control-plane listen address")
	issuer := flag.String("issuer", "http://127.0.0.1:22000", "Identity issuer origin")
	network := flag.String("network", "indexus-aws", "Authentication network")
	bootstrap := flag.String("bootstrap", "127.0.0.1", "Bootstrap IP addresses")
	template := flag.String("launchTemplate", "", "AWS launch template")
	region := flag.String("region", "eu-west-3", "AWS region")
	local := flag.String("localDir", "", "Local process scripts, instead of AWS")
	max := flag.Int("spawnMax", 1, "Maximum extra instances; 0 delegates capacity to localDir hooks")
	// The node already keeps one scale-up in flight until it lands (SCALE-1);
	// a long wait here also stops a hot vnode that needs a second split.
	requesterCooldown := flag.Duration("requesterCooldown", 3*time.Minute, "Minimum time between two scale-ups asked by the same vnode")
	readyReserve := flag.Float64("readyReservePct", 15, "Percentage of used CPU above 30% fleet utilization reserved for additional receivers (0..100)")
	flag.Parse()
	if !(*readyReserve >= 0 && *readyReserve <= 100) {
		return errors.New("readyReservePct must be between 0 and 100")
	}
	if *max < 0 || *max == 0 && *local == "" {
		return errors.New("spawnMax must be positive, or 0 with localDir capacity management")
	}
	if (*template == "") == (*local == "") {
		return errors.New("choose exactly one of launchTemplate or localDir")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(*issuer, "/")+"/v1/network/pubkey", nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("issuer HTTP %d", response.StatusCode)
	}
	var identity struct {
		PublicKey string `json:"public_key"`
		NetworkID string `json:"network_id"`
	}
	if err := json.NewDecoder(response.Body).Decode(&identity); err != nil {
		return err
	}
	if identity.NetworkID != *network {
		return errors.New("issuer network mismatch")
	}
	key, err := auth.ParsePublicKeyBase64(identity.PublicKey)
	if err != nil {
		return err
	}
	verifier := auth.NewVerifier(*network, key)
	server := provisioner.NewServer(identity.PublicKey)
	server.BootstrapIPs = strings.Split(*bootstrap, ",")
	server.LaunchTemplateID = *template
	server.Region = *region
	server.LocalDir = *local
	server.SpawnMaxExtra = *max
	server.ScaleCooldown = *requesterCooldown
	if !(*bootCPU >= 0 && *bootCPU <= 100) {
		return errors.New("bootCPUTarget must be between 0 and 100")
	}
	server.BootCPUTarget = *bootCPU / 100
	if !(*hostRelief >= 0 && *hostRelief <= 100) {
		return errors.New("hostReliefTarget must be between 0 and 100")
	}
	server.HostReliefTarget = *hostRelief / 100
	server.ReliefByLoad = *reliefByLoad
	server.BootPerWaiter = *bootPerWaiter
	if *spareMachines < 0 {
		return errors.New("spareMachines must not be negative")
	}
	server.SpareMachines = *spareMachines
	server.ControlMachine = *controlMachine
	if *apiCooldown < 0 {
		return errors.New("apiCooldown must not be negative")
	}
	server.GlobalAPICooldown = *apiCooldown
	if server.GlobalAPICooldown == 0 {
		server.GlobalAPICooldown = time.Nanosecond // zero would mean the default of 2 s
	}
	server.ReadyReservePct = *readyReserve
	if *local != "" {
		server.LaunchTemplateID = "local"
	}
	return server.Serve(ctx, *addr, func(r *http.Request) bool {
		raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			return false
		}
		token, err := auth.DecodeToken(raw)
		return err == nil && verifier.VerifyClientToken(token) == nil && token.HasScope("write")
	})
}
