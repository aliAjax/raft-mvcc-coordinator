package application

import (
	"context"
	"errors"
	td "github.com/enterprise-labs/raft-mvcc-coordinator/internal/transaction/domain"
	"testing"
)

func TestIdempotencyReplayAndConflict(t *testing.T) {
	s := New(td.NewMemoryRepository())
	ctx := context.Background()
	if err := s.Complete(ctx, "key", []byte("body"), 2, 3); err != nil {
		t.Fatal(err)
	}
	got, replay, err := s.Begin(ctx, "key", []byte("body"))
	if err != nil || !replay || got.Index != 3 {
		t.Fatalf("got=%+v replay=%v err=%v", got, replay, err)
	}
	_, _, err = s.Begin(ctx, "key", []byte("different"))
	if !errors.Is(err, td.ErrConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}
}
