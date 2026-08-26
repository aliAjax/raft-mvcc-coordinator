package domain

import (
	"context"
	"sync"

	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/domain"
)

type Subscription struct {
	ID     uint64
	Prefix string
	Cursor uint64
	C      chan md.Event
	Done   chan struct{}
	once   sync.Once
}
func (s *Subscription) CursorValue() uint64 { return s.Cursor }
type Hub struct {
	mu   sync.RWMutex
	next uint64
	subs map[uint64]*Subscription
}

func New() *Hub { return &Hub{subs: map[uint64]*Subscription{}} }
func (h *Hub) Watch(ctx context.Context, prefix string, cursor uint64) (*Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.next++
	s := &Subscription{ID: h.next, Prefix: prefix, Cursor: cursor, C: make(chan md.Event, 128), Done: make(chan struct{})}
	h.subs[s.ID] = s
	return s, nil
}
func (h *Hub) Publish(events []md.Event) {
	h.mu.RLock()
	list := make([]*Subscription, 0, len(h.subs))
	for _, s := range h.subs {
		list = append(list, s)
	}
	h.mu.RUnlock()
	for _, e := range events {
		for _, s := range list {
			if e.Revision <= s.Cursor || len(e.Key) < len(s.Prefix) || e.Key[:len(s.Prefix)] != s.Prefix {
				continue
			}
			select {
			case s.C <- e:
				s.Cursor = e.Revision
			default:
			}
		}
	}
}
func (h *Hub) Close(s *Subscription) {
	if s == nil {
		return
	}
	s.once.Do(func() { h.mu.Lock(); delete(h.subs, s.ID); h.mu.Unlock(); close(s.Done); close(s.C) })
}
