package infrastructure

import (
	"context"
	"fmt"
	"net"
)

type Resolver interface {
	LookupHost(context.Context, string) ([]string, error)
}
type hostResolver interface {
	LookupHost(context.Context, string) ([]string, error)
}
type NetResolver struct{ resolver hostResolver }

func NewResolver() *NetResolver { return &NetResolver{resolver: net.DefaultResolver} }
func (r *NetResolver) LookupHost(ctx context.Context, host string) ([]string, error) {
	addresses, err := r.resolver.LookupHost(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("resolve peer host %s: %v", host, err)
	}
	return addresses, nil
}
