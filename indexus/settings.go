package indexus

import (
	"fmt"
	"net"
	"os"
	"time"
)

type Settings struct {
	id           []byte
	name         string
	ip           string
	ips          map[string]any
	port         int
	delay        time.Duration
	delegation   int
	memRefusePct float64
}

func NewSettings(name string, port int, delay time.Duration, delegation int) (*Settings, error) {
	id, err := BASE64.Decode(name)
	if err != nil {
		return nil, err
	}
	return &Settings{id: id, name: name, ip: "127.0.0.1", ips: getPublicIPs(), port: port, delay: delay, delegation: delegation, memRefusePct: envFloat("INDEXUS_MEM_REFUSE_PCT", 60)}, nil
}

func (s *Settings) SetMemRefusePct(pct float64) {
	if pct > 0 {
		s.memRefusePct = pct
	}
}
func (s *Settings) DelegationSize() int { return s.delegation }

func (s *Settings) SetAdvertise(addrs ...string) {
	ips := make(map[string]any, len(addrs))
	for i, a := range addrs {
		if a == "" {
			continue
		}
		ips[a] = nil
		if i == 0 {
			s.ip = a
		}
	}
	if len(ips) > 0 {
		s.ips = ips
	}
}

func getPublicIPs() map[string]any {
	ips := make(map[string]any)
	interfaces, err := net.Interfaces()
	if err != nil {
		return map[string]any{"error": err.Error()}
	}

	for _, iface := range interfaces {
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {

			var ip net.IP
			switch v := addr.(type) {
			case *net.IPNet:
				ip = v.IP
			case *net.IPAddr:
				ip = v.IP
			}

			if ip == nil || ip.IsLoopback() {
				continue
			}

			if isPrivateIP(ip) {
				continue
			}

			ips[ip.String()] = nil
		}
	}

	return ips
}

func isPrivateIP(ip net.IP) bool {
	return isPrivateIPv4(ip) || isPrivateIPv6(ip)
}

func isPrivateIPv4(ip net.IP) bool {
	ip = ip.To4()
	if ip == nil {
		return false
	}
	switch {
	case ip[0] == 10:
		return true
	case ip[0] == 172 && ip[1]&0xf0 == 16:
		return true
	case ip[0] == 192 && ip[1] == 168:
		return true
	default:
		return false
	}
}

func isPrivateIPv6(ip net.IP) bool {
	ip = ip.To16()
	if ip == nil || ip.To4() != nil {
		return false
	}

	return ip[0]&0xfe == 0xfc
}

func envInt(key string, def int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return def
	}
	var n int
	if _, err := fmt.Sscanf(raw, "%d", &n); err != nil {
		return def
	}
	return n
}

func envFloat(key string, def float64) float64 {
	raw := os.Getenv(key)
	if raw == "" {
		return def
	}
	var n float64
	if _, err := fmt.Sscanf(raw, "%f", &n); err != nil {
		return def
	}
	return n
}
