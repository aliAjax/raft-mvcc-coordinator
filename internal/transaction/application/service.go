package application

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	td "github.com/enterprise-labs/raft-mvcc-coordinator/internal/transaction/domain"
	"time"
)

type Service struct{ repo td.Repository }

func New(repo td.Repository) *Service { return &Service{repo: repo} }
func Digest(data []byte) string       { sum := sha256.Sum256(data); return hex.EncodeToString(sum[:]) }
func (s *Service) Begin(ctx context.Context, key string, body []byte) (td.Result, bool, error) {
	if key == "" {
		return td.Result{}, false, fmt.Errorf("idempotency key is required")
	}
	old, ok, err := s.repo.Find(ctx, key)
	if err != nil {
		return td.Result{}, false, fmt.Errorf("find idempotency key: %w", err)
	}
	if ok && old.Digest != Digest(body) {
		return td.Result{}, false, fmt.Errorf("idempotency conflict: %v", td.ErrConflict)
	}
	return old, ok, nil
}
func (s *Service) Complete(ctx context.Context, key string, body []byte, revision, index uint64) error {
	return s.repo.Save(ctx, td.Result{Key: key, Digest: Digest(body), Revision: revision, Index: index, CreatedAt: time.Now().UTC()})
}
