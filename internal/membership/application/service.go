package application

import (
	"context"
	"encoding/json"
	"fmt"
	ca "github.com/enterprise-labs/raft-mvcc-coordinator/internal/consensus/application"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/membership/domain"
)

type Service struct {
	cluster *md.Cluster
	raft    *ca.Raft
}

func New(c *md.Cluster, r *ca.Raft) *Service { return &Service{cluster: c, raft: r} }
func (s *Service) Change(ctx context.Context, next []md.Member) (md.Configuration, error) {
	cfg, err := s.cluster.BeginJoint(next)
	if err != nil {
		return cfg, err
	}
	data, _ := json.Marshal(cfg)
	if _, err := s.raft.Propose(ctx, "membership", data); err != nil {
		return cfg, fmt.Errorf("commit joint membership: %w", err)
	}
	cfg, err = s.cluster.Finalize()
	if err != nil {
		return cfg, err
	}
	data, _ = json.Marshal(cfg)
	if _, err := s.raft.Propose(ctx, "membership", data); err != nil {
		return cfg, fmt.Errorf("commit final membership: %w", err)
	}
	return cfg, nil
}
