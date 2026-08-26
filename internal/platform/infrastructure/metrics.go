package infrastructure

import (
	"fmt"
)

type Metrics struct {
	requests   uint64
	writes     uint64
	watchDrops uint64
}

func (m *Metrics) Request()   { m.requests++ }
func (m *Metrics) Write()     { m.writes++ }
func (m *Metrics) WatchDrop() { m.watchDrops++ }
func (m *Metrics) Prometheus() string {
	return fmt.Sprintf("# HELP coordinator_requests_total HTTP requests\n# TYPE coordinator_requests_total counter\ncoordinator_requests_total %d\ncoordinator_writes_total %d\ncoordinator_watch_drops_total %d\n", m.requests, m.writes, m.watchDrops)
}
