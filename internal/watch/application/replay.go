package application

import (
	"context"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/domain"
	wd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/watch/domain"
)

func SubscribeWithReplay(ctx context.Context, store *md.Store, hub *wd.Hub, prefix string, cursor uint64) (*wd.Subscription, []md.Event, error) {
	sub, err := hub.Watch(ctx, prefix, cursor)
	if err != nil {
		return nil, nil, err
	}
	all := store.EventsSince(cursor)
	filtered := make([]md.Event, 0, len(all))
	for _, e := range all {
		if len(e.Key) >= len(prefix) && e.Key[:len(prefix)] == prefix {
			filtered = append(filtered, e)
		}
	}
	return sub, filtered, nil
}
