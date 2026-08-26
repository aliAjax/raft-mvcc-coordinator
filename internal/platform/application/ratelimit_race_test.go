package application

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestRateLimiterConcurrentNoRace(t *testing.T) {
	bucket := NewBucket(32, 32)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var allowed int64

	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if bucket.Allow() {
				atomic.AddInt64(&allowed, 1)
			}
			_ = bucket.Available()
		}()
	}

	close(start)
	wg.Wait()

	if allowed > int64(bucket.capacity) {
		t.Fatalf("bucket admitted %d requests, want at most %d", allowed, int64(bucket.capacity))
	}
	if bucket.Available() < 0 || bucket.Available() > bucket.capacity {
		t.Fatalf("bucket has invalid token count: %f", bucket.Available())
	}
}
