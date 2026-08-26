package application

import (
	"sync"
	"time"
)

type Bucket struct {
	mu       sync.Mutex
	capacity float64
	tokens   float64
	rate     float64
	updated  time.Time
}

func NewBucket(rate, burst int) *Bucket {
	if rate < 1 {
		rate = 1
	}
	if burst < 1 {
		burst = rate
	}
	return &Bucket{capacity: float64(burst), tokens: float64(burst), rate: float64(rate), updated: time.Now()}
}
func (b *Bucket) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(b.updated).Seconds()
	b.tokens += elapsed * b.rate
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}
	b.updated = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
func (b *Bucket) Available() float64 { b.mu.Lock(); defer b.mu.Unlock(); return b.tokens }
