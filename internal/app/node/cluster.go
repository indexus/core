package node

import (
	"context"
	"strings"
	"sync/atomic"

	"github.com/indexus/go-indexus-core/indexus"
	"github.com/indexus/go-indexus-core/internal/adapter/meshhttp"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
)

type clusterBoot struct {
	config     Config
	mesh       *mesh.Service
	endpoint   string
	bootstraps []string
	store      *storage.Store
	client     *meshhttp.Client
	ready      atomic.Bool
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
	if b.mesh != nil {
		b.mesh.Close()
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
