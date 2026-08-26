package domain

import (
	"context"
	"errors"
	"testing"
)

func TestDeleteHidesOlderVersionButHistoricalReadWorks(t *testing.T) {
	s := New()
	ctx := context.Background()
	rev1, _, err := s.Apply(ctx, []Operation{{Type: "put", Key: "/a", Value: []byte("one")}})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = s.Apply(ctx, []Operation{{Type: "delete", Key: "/a"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, "/a", 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("latest read should be absent, got %v", err)
	}
	v, err := s.Get(ctx, "/a", rev1)
	if err != nil || string(v.Value) != "one" {
		t.Fatalf("historical read=%q err=%v", v.Value, err)
	}
}
func TestTransactionComparisonBranches(t *testing.T) {
	s := New()
	ctx := context.Background()
	_, _, _ = s.Apply(ctx, []Operation{{Type: "put", Key: "/version", Value: []byte("v1")}})
	txn := Txn{If: []Compare{{Key: "/version", Target: "value", Op: "=", Value: "v1"}}, Then: []Operation{{Type: "put", Key: "/leader", Value: []byte("n1")}}, Else: []Operation{{Type: "put", Key: "/leader", Value: []byte("n2")}}}
	_, _, ok, err := s.Txn(ctx, txn)
	if err != nil || !ok {
		t.Fatalf("txn ok=%v err=%v", ok, err)
	}
	v, _ := s.Get(ctx, "/leader", 0)
	if string(v.Value) != "n1" {
		t.Fatalf("unexpected leader %q", v.Value)
	}
}
