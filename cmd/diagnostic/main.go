// diagnostic runs the same node application with explicit loopback profiling.
package main

import (
	nodeapp "github.com/indexus/go-indexus-core/internal/app/node"
	"github.com/indexus/go-indexus-core/internal/diagnostics"
)

var version = "dev"
var commit = "none"

func main() { nodeapp.Main(version, commit, diagnostics.Start) }
