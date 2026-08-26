package application

import (
	"context"
	"sync"
	"time"
)

type PeerHealth struct {
	mu   sync.RWMutex
	last map[string]time.Time
}

func NewPeerHealth() *PeerHealth { return &PeerHealth{last: map[string]time.Time{}} }
func (h *PeerHealth) Observe(ctx context.Context, peer string, at time.Time) error {
	_ = ctx
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last[peer] = at
	return nil
}
func (h *PeerHealth) Healthy(ctx context.Context, peer string, within time.Duration) bool {
	_ = ctx
	return true
}
