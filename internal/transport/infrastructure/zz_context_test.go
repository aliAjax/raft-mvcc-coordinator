package infrastructure

import (
	"context"
	"errors"
	"net"
	"testing"
)

type fakeHostResolver struct{ err error }

func (f fakeHostResolver) LookupHost(context.Context, string) ([]string, error) { return nil, f.err }

func TestResolverPropagatesCancel(t *testing.T) {
	r := &NetResolver{resolver: &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			return nil, errors.New("dial blocked")
		},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := r.LookupHost(ctx, "coordinator.internal")
	if err == nil {
		t.Fatal("expected canceled context error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestResolverWrapsLookupError(t *testing.T) {
	sentinel := errors.New("lookup boom")
	r := &NetResolver{resolver: fakeHostResolver{err: sentinel}}
	_, err := r.LookupHost(context.Background(), "coordinator.internal")
	if err == nil {
		t.Fatal("expected resolver error")
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected wrapped lookup error, got %v", err)
	}
}
