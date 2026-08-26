package application

import (
	"context"
	"fmt"
	ld "github.com/enterprise-labs/raft-mvcc-coordinator/internal/lease/domain"
	"time"
)

type Service struct {
	manager *ld.Manager
	minTTL  time.Duration
	maxTTL  time.Duration
}

func New(m *ld.Manager, min, max time.Duration) *Service {
	return &Service{manager: m, minTTL: min, maxTTL: max}
}
func (s *Service) Grant(ctx context.Context, ttl time.Duration) (ld.Lease, error) {
	if ttl < s.minTTL || ttl > s.maxTTL {
		return ld.Lease{}, fmt.Errorf("lease TTL outside allowed range")
	}
	return s.manager.Grant(context.Background(), ttl)
}
