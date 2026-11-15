// The node with HTTP/3 (NET-1): cmd/node of the core module, plus
// meshquic. Build it from core/quic: go build -o node ./cmd/node.
package main

import (
	nodeapp "github.com/indexus/go-indexus-core/internal/app/node"
	"github.com/indexus/go-indexus-core/quic/meshquic"
)

var version = "dev"
var commit = "none"

func main() {
	meshquic.Install()
	nodeapp.Main(version, commit, nil)
}
