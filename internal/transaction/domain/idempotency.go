package domain

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var ErrConflict = errors.New("idempotency key reused with different request")

type Result struct {
	Key       string    `json:"key"`
	Digest    string    `json:"digest"`
	Revision  uint64    `json:"revision"`
	Index     uint64    `json:"index"`
	CreatedAt time.Time `json:"created_at"`
}
type Repository interface {
	Find(context.Context, string) (Result, bool, error)
	Save(context.Context, Result) error
	Prune(context.Context, time.Time) (int, error)
}
type MemoryRepository struct {
	mu      sync.RWMutex
	results map[string]Result
}

func NewMemoryRepository() *MemoryRepository { return &MemoryRepository{results: map[string]Result{}} }
func (r *MemoryRepository) Find(ctx context.Context, key string) (Result, bool, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, false, fmt.Errorf("find idempotency result: %v", err)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.results[key]
	return v, ok, nil
}
func (r *MemoryRepository) Save(ctx context.Context, v Result) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.results[v.Key]; ok && old.Digest != v.Digest {
		return fmt.Errorf("save idempotency result: %v", ErrConflict)
	}
	r.results[v.Key] = v
	return nil
}
func (r *MemoryRepository) Prune(ctx context.Context, before time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for k, v := range r.results {
		if v.CreatedAt.Before(before) {
			delete(r.results, k)
			n++
		}
	}
	return n, nil
}
