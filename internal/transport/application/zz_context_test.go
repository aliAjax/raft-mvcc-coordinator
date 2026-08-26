package application

import (
	"context"
	"testing"
	"time"
)

func TestPeerHealthObserveRejectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	h := NewPeerHealth()
	if err := h.Observe(ctx, "peer-1", time.Now()); err == nil {
		t.Fatal("expected canceled context error")
	}
}

func TestPeerHealthHealthyRejectsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	h := NewPeerHealth()
	if h.Healthy(ctx, "peer-1", time.Minute) {
		t.Fatal("expected canceled context to report unhealthy")
	}
}
