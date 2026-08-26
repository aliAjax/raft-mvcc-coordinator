package adapter

import (
	"context"
	"sync"
	"time"
)

type Event struct {
	Key      string    `json:"key"`
	Outcome  string    `json:"outcome"`
	Revision uint64    `json:"revision"`
	At       time.Time `json:"at"`
}
type Audit struct {
	mu     sync.Mutex
	events []Event
}

func (a *Audit) Record(ctx context.Context, e Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	e.At = time.Now().UTC()
	a.events = append(a.events, e)
	return nil
}
func (a *Audit) Events() []Event {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]Event(nil), a.events...)
}
