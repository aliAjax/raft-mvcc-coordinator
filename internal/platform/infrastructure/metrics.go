package infrastructure

import (
	"fmt"
	"sync/atomic"
)

type Metrics struct {
	requests   uint64
	writes     uint64
	watchDrops uint64
}

func (m *Metrics) Request()   { atomic.AddUint64(&m.requests, 1) }
func (m *Metrics) Write()     { atomic.AddUint64(&m.writes, 1) }
func (m *Metrics) WatchDrop() { atomic.AddUint64(&m.watchDrops, 1) }
func (m *Metrics) Prometheus() string {
	return fmt.Sprintf("# HELP coordinator_requests_total HTTP requests\n# TYPE coordinator_requests_total counter\ncoordinator_requests_total %d\ncoordinator_writes_total %d\ncoordinator_watch_drops_total %d\n", atomic.LoadUint64(&m.requests), atomic.LoadUint64(&m.writes), atomic.LoadUint64(&m.watchDrops))
}
