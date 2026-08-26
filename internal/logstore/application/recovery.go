package application

import (
	"context"
	"fmt"
	ld "github.com/enterprise-labs/raft-mvcc-coordinator/internal/logstore/domain"
)

type Replayer struct {
	wal   ld.WAL
	apply func(context.Context, ld.Entry) error
}

func NewReplayer(w ld.WAL, apply func(context.Context, ld.Entry) error) *Replayer {
	return &Replayer{wal: w, apply: apply}
}
func (r *Replayer) Replay(ctx context.Context, from uint64) (uint64, error) {
	entries, err := r.wal.Entries(ctx, from)
	if err != nil {
		return 0, fmt.Errorf("read recovery log: %v", err)
	}
	var last uint64
	for _, entry := range entries {
		if err := r.apply(ctx, entry); err != nil {
			return last, fmt.Errorf("apply recovery entry %d: %v", entry.Index, err)
		}
		last = entry.Index
	}
	return last, nil
}
