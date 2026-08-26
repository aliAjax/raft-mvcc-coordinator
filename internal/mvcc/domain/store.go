package domain

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrNotFound = errors.New("key not found")

type Version struct {
	Revision  uint64    `json:"revision"`
	Value     []byte    `json:"value"`
	Deleted   bool      `json:"deleted"`
	CreatedAt time.Time `json:"created_at"`
}
type Event struct {
	Revision uint64 `json:"revision"`
	Key      string `json:"key"`
	Value    []byte `json:"value,omitempty"`
	Type     string `json:"type"`
}
type Compare struct {
	Key      string `json:"key"`
	Revision uint64 `json:"revision,omitempty"`
	Value    string `json:"value,omitempty"`
	Target   string `json:"target"`
	Op       string `json:"op"`
}
type Operation struct {
	Type    string `json:"type"`
	Key     string `json:"key"`
	Value   []byte `json:"value,omitempty"`
	LeaseID int64  `json:"lease_id,omitempty"`
}
type Txn struct {
	If   []Compare   `json:"if"`
	Then []Operation `json:"then"`
	Else []Operation `json:"else"`
}
type Store struct {
	mu         sync.RWMutex
	current    uint64
	data       map[string][]Version
	events     []Event
	compacted  uint64
	leaseKeys  map[int64]map[string]struct{}
	txnResults map[string]bool
}

type State struct {
	Revision  uint64               `json:"revision"`
	Compacted uint64               `json:"compacted"`
	Data      map[string][]Version `json:"data"`
}

func New() *Store {
	return &Store{data: map[string][]Version{}, leaseKeys: map[int64]map[string]struct{}{}, txnResults: map[string]bool{}}
}
func (s *Store) Get(ctx context.Context, key string, rev uint64) (Version, error) {
	if err := ctx.Err(); err != nil {
		return Version{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if rev == 0 {
		rev = s.current
	}
	vs := s.data[key]
	for i := len(vs) - 1; i >= 0; i-- {
		if vs[i].Revision <= rev {
			if vs[i].Deleted {
				return Version{}, ErrNotFound
			}
			return clone(vs[i]), nil
		}
	}
	return Version{}, ErrNotFound
}
func (s *Store) Range(ctx context.Context, prefix string, rev uint64) (map[string]Version, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if rev == 0 {
		rev = s.current
	}
	out := map[string]Version{}
	for k := range s.data {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			for i := len(s.data[k]) - 1; i >= 0; i-- {
				v := s.data[k][i]
				if v.Revision <= rev {
					if !v.Deleted {
						out[k] = clone(v)
					}
					break
				}
			}
		}
	}
	return out, nil
}
func (s *Store) Apply(ctx context.Context, ops []Operation) (uint64, []Event, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current++
	rev := s.current
	events := make([]Event, 0, len(ops))
	for _, op := range ops {
		if op.Key == "" {
			return 0, nil, errors.New("empty key")
		}
		v := Version{Revision: rev, Value: append([]byte(nil), op.Value...), CreatedAt: time.Now().UTC()}
		event := Event{Revision: rev, Key: op.Key, Value: append([]byte(nil), op.Value...), Type: op.Type}
		if op.Type == "delete" {
			v.Deleted = true
			event.Value = nil
		}
		s.data[op.Key] = append(s.data[op.Key], v)
		events = append(events, event)
		if op.LeaseID != 0 {
			if s.leaseKeys[op.LeaseID] == nil {
				s.leaseKeys[op.LeaseID] = map[string]struct{}{}
			}
			s.leaseKeys[op.LeaseID][op.Key] = struct{}{}
		}
	}
	s.events = append(s.events, events...)
	return rev, events, nil
}
func (s *Store) Txn(ctx context.Context, t Txn) (uint64, []Event, bool, error) {
	return s.TxnWithID(ctx, "", t)
}
func (s *Store) TxnWithID(ctx context.Context, id string, t Txn) (uint64, []Event, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ok := true
	for _, c := range t.If {
		v := s.latest(c.Key)
		switch c.Target {
		case "revision":
			ok = ok && compareNum(v.Revision, c.Revision, c.Op)
		case "value":
			ok = ok && compareString(string(v.Value), c.Value, c.Op)
		default:
			ok = false
		}
	}
	ops := t.Then
	if !ok {
		ops = t.Else
	}
	s.current++
	rev := s.current
	events := []Event{}
	for _, op := range ops {
		v := Version{Revision: rev, Value: append([]byte(nil), op.Value...), CreatedAt: time.Now().UTC()}
		e := Event{Revision: rev, Key: op.Key, Value: append([]byte(nil), op.Value...), Type: op.Type}
		if op.Type == "delete" {
			v.Deleted = true
			e.Value = nil
		}
		s.data[op.Key] = append(s.data[op.Key], v)
		events = append(events, e)
	}
	s.events = append(s.events, events...)
	if id != "" {
		s.txnResults[id] = ok
	}
	return rev, events, ok, nil
}
func (s *Store) TxnResult(id string) (bool, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.txnResults[id]
	return v, ok
}
func (s *Store) latest(key string) Version {
	vs := s.data[key]
	if len(vs) == 0 {
		return Version{}
	}
	return vs[len(vs)-1]
}
func (s *Store) Compact(rev uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rev > s.current {
		rev = s.current
	}
	removed := 0
	for k, vs := range s.data {
		keep := []Version{}
		for _, v := range vs {
			if v.Revision >= rev {
				keep = append(keep, v)
			} else {
				removed++
			}
		}
		if len(keep) == 0 {
			delete(s.data, k)
		} else {
			s.data[k] = keep
		}
	}
	s.compacted = rev
	return removed
}
func (s *Store) EventsSince(rev uint64) []Event {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []Event{}
	for _, e := range s.events {
		if e.Revision >= rev && e.Revision > s.compacted {
			out = append(out, e)
		}
	}
	return out
}
func (s *Store) CurrentRevision() uint64 { s.mu.RLock(); defer s.mu.RUnlock(); return s.current }
func (s *Store) Snapshot() State {
	s.mu.RLock()
	defer s.mu.RUnlock()
	state := State{Revision: s.current, Compacted: s.compacted, Data: make(map[string][]Version, len(s.data))}
	for key, versions := range s.data {
		copied := make([]Version, len(versions))
		for i, v := range versions {
			copied[i] = clone(v)
		}
		state.Data[key] = copied
	}
	return state
}
func (s *Store) Restore(state State) error {
	if state.Compacted > state.Revision {
		return errors.New("compacted revision exceeds current revision")
	}
	data := make(map[string][]Version, len(state.Data))
	for key, versions := range state.Data {
		var previous uint64
		for i, v := range versions {
			if v.Revision == 0 || v.Revision > state.Revision || (i > 0 && v.Revision < previous) {
				return errors.New("invalid snapshot version order")
			}
			previous = v.Revision
		}
		copied := make([]Version, len(versions))
		for i, v := range versions {
			copied[i] = clone(v)
		}
		data[key] = copied
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current = state.Revision
	s.compacted = state.Compacted
	s.data = data
	s.events = nil
	return nil
}
func clone(v Version) Version { v.Value = append([]byte(nil), v.Value...); return v }
func compareNum(a, b uint64, op string) bool {
	switch op {
	case "=":
		return a == b
	case ">":
		return a > b
	case ">=":
		return a >= b
	case "<":
		return a < b
	case "<=":
		return a <= b
	}
	return false
}
func compareString(a, b, op string) bool {
	switch op {
	case "=":
		return a == b
	case "!=":
		return a != b
	}
	return false
}
