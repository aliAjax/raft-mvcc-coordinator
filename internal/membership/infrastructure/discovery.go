package infrastructure

import (
	"context"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/membership/domain"
	"sort"
)

type StaticDiscovery struct{ members []md.Member }

func NewStaticDiscovery(members []md.Member) *StaticDiscovery {
	return &StaticDiscovery{members: append([]md.Member(nil), members...)}
}
func (d *StaticDiscovery) Discover(ctx context.Context) ([]md.Member, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := append([]md.Member(nil), d.members...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}
