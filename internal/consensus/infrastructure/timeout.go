package infrastructure

import (
	"math/rand"
	"sync"
	"time"
)

type TimeoutSource struct {
	mu        sync.Mutex
	random    *rand.Rand
	candidate bool
}

func NewTimeoutSource(seed int64) *TimeoutSource {
	return &TimeoutSource{random: rand.New(rand.NewSource(seed))}
}
func (t *TimeoutSource) SetCandidate(candidate bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.candidate = candidate
}
func (t *TimeoutSource) Election(base time.Duration) time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	if base <= 0 {
		return time.Second
	}
	if t.candidate {
		return base
	}
	return base + time.Duration(t.random.Int63n(int64(base/2+1)))
}
