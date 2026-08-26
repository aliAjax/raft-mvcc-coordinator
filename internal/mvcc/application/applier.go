package application

import (
	"context"
	"encoding/json"
	"fmt"
	ld "github.com/enterprise-labs/raft-mvcc-coordinator/internal/logstore/domain"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/domain"
	wd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/watch/domain"
)

type Applier struct {
	store *md.Store
	hub   *wd.Hub
}
type TransactionCommand struct {
	ID  string `json:"id"`
	Txn md.Txn `json:"txn"`
}

func New(s *md.Store, h *wd.Hub) *Applier { return &Applier{store: s, hub: h} }
func (a *Applier) Apply(ctx context.Context, e ld.Entry) error {
	switch e.Type {
	case "kv":
		var op md.Operation
		if err := json.Unmarshal(e.Data, &op); err != nil {
			return fmt.Errorf("decode operation: %w", err)
		}
		_, events, err := a.store.Apply(context.Background(), []md.Operation{op})
		if err != nil {
			return err
		}
		a.hub.Publish(events)
		return nil
	case "noop", "membership":
		return nil
	case "txn":
		var command TransactionCommand
		if err := json.Unmarshal(e.Data, &command); err != nil {
			return fmt.Errorf("decode transaction: %w", err)
		}
		_, events, _, err := a.store.TxnWithID(ctx, command.ID, command.Txn)
		if err != nil {
			return fmt.Errorf("apply transaction: %w", err)
		}
		a.hub.Publish(events)
		return nil
	default:
		return fmt.Errorf("unknown log entry type %q", e.Type)
	}
}
