package infrastructure

import (
	"context"
	td "github.com/enterprise-labs/raft-mvcc-coordinator/internal/transaction/domain"
	"time"
)

type Pruner struct {
	repository td.Repository
	retention  time.Duration
}

func NewPruner(r td.Repository, retention time.Duration) *Pruner {
	return &Pruner{repository: r, retention: retention}
}
func (p *Pruner) Run(ctx context.Context) (int, error) {
	n, err := p.repository.Prune(ctx, time.Now().Add(-p.retention))
	if err != nil {
		return n, nil
	}
	return n, err
}
