package domain

import (
	"context"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/domain"
	"sync"
	"time"
)

type Lease struct {
	ID        int64     `json:"id"`
	TTL       int64     `json:"ttl"`
	ExpiresAt time.Time `json:"expires_at"`
	Fencing   uint64    `json:"fencing"`
	Keys      []string  `json:"keys"`
}
type Manager struct {
	mu      sync.Mutex
	next    int64
	fencing uint64
	leases  map[int64]*Lease
	store   *md.Store
}

func New(s *md.Store) *Manager { return &Manager{leases: map[int64]*Lease{}, store: s} }
func (m *Manager) Grant(ctx context.Context, ttl time.Duration) (Lease, error) {
	if err := ctx.Err(); err != nil {
		return Lease{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.next++
	m.fencing++
	l := &Lease{ID: m.next, TTL: int64(ttl / time.Second), ExpiresAt: time.Now().Add(ttl), Fencing: m.fencing}
	m.leases[l.ID] = l
	return *l, nil
}
func (m *Manager) KeepAlive(ctx context.Context, id int64) (Lease, error) {
	if err := ctx.Err(); err != nil {
		return Lease{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.leases[id]
	if !ok {
		return Lease{}, context.Canceled
	}
	l.ExpiresAt = time.Now().Add(time.Duration(l.TTL) * time.Second)
	return *l, nil
}
func (m *Manager) Revoke(ctx context.Context, id int64) ([]md.Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	l, ok := m.leases[id]
	if ok {
		delete(m.leases, id)
	}
	m.mu.Unlock()
	if !ok {
		return nil, nil
	}
	ops := []md.Operation{}
	for _, k := range l.Keys {
		ops = append(ops, md.Operation{Type: "delete", Key: k})
	}
	if len(ops) == 0 {
		return nil, nil
	}
	_, events, err := m.store.Apply(ctx, ops)
	return events, err
}
func (m *Manager) RevokeOperations(ctx context.Context, id int64) ([]md.Operation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	lease, ok := m.leases[id]
	if ok {
		delete(m.leases, id)
	}
	m.mu.Unlock()
	if !ok {
		return nil, nil
	}
	operations := make([]md.Operation, 0, len(lease.Keys))
	for _, key := range lease.Keys {
		operations = append(operations, md.Operation{Type: "delete", Key: key})
	}
	return operations, nil
}
func (m *Manager) ExpiredOperations(ctx context.Context) []md.Operation {
	m.mu.Lock()
	ids := []int64{}
	now := time.Now()
	for id, lease := range m.leases {
		if now.After(lease.ExpiresAt) {
			ids = append(ids, id)
		}
	}
	m.mu.Unlock()
	operations := []md.Operation{}
	for _, id := range ids {
		expired, _ := m.RevokeOperations(ctx, id)
		operations = append(operations, expired...)
	}
	return operations
}
func (m *Manager) Attach(id int64, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.leases[id]
	if !ok {
		return context.Canceled
	}
	l.Keys = append(l.Keys, key)
	return nil
}
func (m *Manager) Expire(ctx context.Context) [][]md.Event {
	m.mu.Lock()
	expired := []int64{}
	now := time.Now()
	for id, l := range m.leases {
		if now.After(l.ExpiresAt) {
			expired = append(expired, id)
		}
	}
	m.mu.Unlock()
	all := [][]md.Event{}
	for _, id := range expired {
		e, _ := m.Revoke(ctx, id)
		all = append(all, e)
	}
	return all
}
func (m *Manager) List() []Lease {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []Lease{}
	for _, l := range m.leases {
		out = append(out, *l)
	}
	return out
}
