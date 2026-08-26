package adapter

import (
	"context"
	"fmt"
	ld "github.com/enterprise-labs/raft-mvcc-coordinator/internal/logstore/domain"
)

type Inspection struct {
	First   uint64 `json:"first"`
	Last    uint64 `json:"last"`
	Entries int    `json:"entries"`
	Bytes   int    `json:"bytes"`
}

func Inspect(ctx context.Context, wal ld.WAL) (Inspection, error) {
	entries, err := wal.Entries(ctx, 1)
	if err != nil {
		return Inspection{}, fmt.Errorf("inspect WAL: %v", err)
	}
	out := Inspection{Entries: len(entries)}
	for i, e := range entries {
		if i == 0 {
			out.First = e.Index
		}
		out.Last = e.Index
		out.Bytes += len(e.Data)
	}
	return out, nil
}
