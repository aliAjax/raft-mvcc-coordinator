package application

import (
	"sync"
	"time"
)

type PeerHealth struct {
	mu   sync.RWMutex
	last map[string]time.Time
}

func NewPeerHealth() *PeerHealth { return &PeerHealth{last: map[string]time.Time{}} }
func (h *PeerHealth) Observe(peer string, at time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last[peer] = at
}
func (h *PeerHealth) Healthy(peer string, within time.Duration) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	seen, ok := h.last[peer]
	return ok && time.Since(seen) <= within
}
