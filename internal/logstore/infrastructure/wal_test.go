package infrastructure

import (
	"context"
	ld "github.com/enterprise-labs/raft-mvcc-coordinator/internal/logstore/domain"
	"testing"
)

func TestWALRecoversEntries(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, 4096, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(context.Background(), ld.Entry{Index: 1, Term: 2, Type: "kv", Data: []byte("payload")}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := Open(dir, 4096, true)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	entries, err := recovered.Entries(context.Background(), 1)
	if err != nil || len(entries) != 1 || entries[0].Term != 2 {
		t.Fatalf("entries=%+v err=%v", entries, err)
	}
}
