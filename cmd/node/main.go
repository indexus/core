package main

import nodeapp "github.com/indexus/go-indexus-core/internal/app/node"

var version = "dev"
var commit = "none"

func main() { nodeapp.Main(version, commit, nil) }
