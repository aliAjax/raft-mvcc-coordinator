package domain

import (
	"errors"
	"sort"
	"sync"
)

var ErrUnsafeChange = errors.New("membership change would lose quorum")

type Member struct {
	ID     string `json:"id"`
	URL    string `json:"url"`
	Voting bool   `json:"voting"`
	Active bool   `json:"active"`
}
type Configuration struct {
	Version uint64   `json:"version"`
	Joint   bool     `json:"joint"`
	Old     []Member `json:"old,omitempty"`
	Current []Member `json:"current"`
}
type Cluster struct {
	mu     sync.RWMutex
	config Configuration
}

func New(ms []Member) *Cluster {
	return &Cluster{config: Configuration{Version: 1, Current: clone(ms)}}
}
func (c *Cluster) BeginJoint(next []Member) (Configuration, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if voting(next) < 1 {
		return Configuration{}, ErrUnsafeChange
	}
	c.config = Configuration{Version: c.config.Version + 1, Joint: true, Old: clone(c.config.Current), Current: clone(next)}
	return copyConfig(c.config), nil
}
func (c *Cluster) Finalize() (Configuration, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.config.Joint {
		return copyConfig(c.config), nil
	}
	c.config.Old = nil
	c.config.Joint = false
	c.config.Version++
	return copyConfig(c.config), nil
}
func (c *Cluster) Get() Configuration {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return copyConfig(c.config)
}
func (c *Cluster) Quorum() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return voting(c.config.Current)/2 + 1
}
func voting(ms []Member) int {
	n := 0
	for _, m := range ms {
		if m.Voting {
			n++
		}
	}
	return n
}
func clone(ms []Member) []Member {
	out := append([]Member(nil), ms...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
func copyConfig(c Configuration) Configuration {
	c.Old = clone(c.Old)
	c.Current = clone(c.Current)
	return c
}
