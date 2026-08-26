package infrastructure

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestMetricsConcurrentIncrement(t *testing.T) {
	metrics := &Metrics{}
	start := make(chan struct{})
	var wg sync.WaitGroup
	const workers = 128

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			metrics.Request()
			metrics.Write()
			metrics.WatchDrop()
			_ = metrics.Prometheus()
		}()
	}

	close(start)
	wg.Wait()

	out := metrics.Prometheus()
	for _, want := range []string{
		fmt.Sprintf("coordinator_requests_total %d\n", workers),
		fmt.Sprintf("coordinator_writes_total %d\n", workers),
		fmt.Sprintf("coordinator_watch_drops_total %d\n", workers),
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics output %q does not contain %q", out, want)
		}
	}
}
