package adapter

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	app "github.com/enterprise-labs/raft-mvcc-coordinator/internal/platform/application"
	pi "github.com/enterprise-labs/raft-mvcc-coordinator/internal/platform/infrastructure"
)

func TestMiddlewareRateLimitFault(t *testing.T) {
	server := &Server{
		metrics: &pi.Metrics{},
		limiter: app.NewBucket(8, 8),
	}
	handler := server.middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			if i%2 == 0 {
				server.fault.Store(true)
			} else {
				_ = server.fault.Load()
			}
			req := httptest.NewRequest(http.MethodGet, "/v1/status", nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusNoContent && rec.Code != http.StatusTooManyRequests {
				t.Errorf("unexpected status code %d", rec.Code)
			}
		}(i)
	}

	close(start)
	wg.Wait()
}
