package main

import (
	"context"

	"strings"
	"sync/atomic"

	"github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/adapter/clusterwire"
	"github.com/indexus/go-indexus-core/internal/adapter/http/p2p"
	"github.com/indexus/go-indexus-core/internal/auth"
	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/mesh"
)

type clusterBoot struct {
	config     Config
	mesh       *mesh.Service
	endpoint   string
	bootstraps []string
	store      *cluster.DataStore
	client     *clusterwire.Client
	ready      atomic.Bool
}

func configureCluster(config Config, node *indexus.Node, server *p2p.Handler, verifier *auth.Verifier, cert *auth.NodeCert) (*clusterBoot, error) {
	return configureMesh(config, node, server, verifier, cert)
}
func (b *clusterBoot) Start(ctx context.Context, node *indexus.Node) error {
	if b == nil {
		return nil
	}
	return b.startMesh(ctx, node)
}
func (b *clusterBoot) Close() error {
	if b == nil || b.store == nil {
		return nil
	}
	return b.store.Close()
}
func splitValues(raw string) []string {
	var values []string
	for _, value := range strings.Split(raw, ",") {
		if value = strings.TrimSpace(value); value != "" {
			values = append(values, value)
		}
	}
	return values
}
