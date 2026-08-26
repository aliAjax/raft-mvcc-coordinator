package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/enterprise-labs/raft-mvcc-coordinator/internal/consensus/application"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

const grpcServiceName = "coordinator.v1.Coordinator"

type GRPCService struct{ server *Server }

func NewGRPCService(server *Server) *GRPCService { return &GRPCService{server: server} }

func (g *GRPCService) Get(ctx context.Context, req *structpb.Struct) (*structpb.Struct, error) {
	key := stringField(req, "key")
	revision := uint64(numberField(req, "revision"))
	value, err := g.server.store.Get(ctx, key, revision)
	if errors.Is(err, md.ErrNotFound) {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read MVCC key: %v", err)
	}
	return newStruct(map[string]interface{}{"key": key, "value": string(value.Value), "revision": float64(value.Revision)})
}

func (g *GRPCService) Put(ctx context.Context, req *structpb.Struct) (*structpb.Struct, error) {
	key, value := stringField(req, "key"), stringField(req, "value")
	idempotencyKey := stringField(req, "idempotency_key")
	if key == "" || idempotencyKey == "" {
		return nil, status.Error(codes.InvalidArgument, "key and idempotency_key are required")
	}
	body, _ := json.Marshal(map[string]interface{}{"key": key, "value": value, "lease_id": numberField(req, "lease_id")})
	old, replay, err := g.server.idempotency.Begin(ctx, idempotencyKey, body)
	if err != nil {
		return nil, status.Error(codes.AlreadyExists, err.Error())
	}
	if replay {
		return newStruct(map[string]interface{}{"index": float64(old.Index), "revision": float64(old.Revision), "replayed": true})
	}
	op := md.Operation{Type: "put", Key: key, Value: []byte(value), LeaseID: int64(numberField(req, "lease_id"))}
	data, _ := json.Marshal(op)
	entry, err := g.server.raft.Propose(ctx, "kv", data)
	if errors.Is(err, application.ErrNotLeader) {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	revision := g.server.store.CurrentRevision()
	_ = g.server.idempotency.Complete(ctx, idempotencyKey, body, revision, entry.Index)
	if op.LeaseID != 0 {
		_ = g.server.leases.Attach(op.LeaseID, key)
	}
	return newStruct(map[string]interface{}{"index": float64(entry.Index), "revision": float64(revision), "replayed": false})
}

func (g *GRPCService) Status(context.Context, *structpb.Struct) (*structpb.Struct, error) {
	s := g.server.raft.Status()
	return newStruct(map[string]interface{}{"node_id": s.NodeID, "state": string(s.State), "term": float64(s.Term), "leader_id": s.LeaderID, "commit_index": float64(s.CommitIndex), "last_applied": float64(s.LastApplied)})
}

func (g *GRPCService) GrantLease(ctx context.Context, req *structpb.Struct) (*structpb.Struct, error) {
	ttl := int64(numberField(req, "ttl"))
	if ttl <= 0 {
		return nil, status.Error(codes.InvalidArgument, "ttl must be positive")
	}
	lease, err := g.server.leases.Grant(ctx, time.Duration(ttl)*time.Second)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return newStruct(map[string]interface{}{"id": float64(lease.ID), "ttl": float64(lease.TTL), "fencing_token": float64(lease.Fencing), "expires_at": lease.ExpiresAt.Format(time.RFC3339Nano)})
}

func (g *GRPCService) Watch(req *structpb.Struct, stream grpc.ServerStream) error {
	prefix := stringField(req, "prefix")
	cursor := uint64(numberField(req, "cursor"))
	sub, err := g.server.watches.Watch(stream.Context(), prefix, cursor)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	defer g.server.watches.Close(sub)
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case event, ok := <-sub.C:
			if !ok {
				return nil
			}
			message, err := newStruct(map[string]interface{}{"type": event.Type, "key": event.Key, "value": string(event.Value), "revision": float64(event.Revision)})
			if err != nil {
				return err
			}
			if err := stream.SendMsg(message); err != nil {
				return err
			}
		}
	}
}

func RegisterGRPC(registrar grpc.ServiceRegistrar, service *GRPCService) {
	registrar.RegisterService(&grpcServiceDesc, service)
}

func UnaryAuthInterceptor(token string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if token != "" {
			values := metadata.ValueFromIncomingContext(ctx, "authorization")
			if len(values) == 0 || values[0] != "Bearer "+token {
				return nil, status.Error(codes.Unauthenticated, "valid bearer token required")
			}
		}
		return handler(ctx, req)
	}
}

func StreamAuthInterceptor(token string) grpc.StreamServerInterceptor {
	return func(srv interface{}, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if token != "" {
			values := metadata.ValueFromIncomingContext(stream.Context(), "authorization")
			if len(values) == 0 || values[0] != "Bearer "+token {
				return status.Error(codes.Unauthenticated, "valid bearer token required")
			}
		}
		return handler(srv, stream)
	}
}

func newStruct(fields map[string]interface{}) (*structpb.Struct, error) {
	value, err := structpb.NewStruct(fields)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode response: %v", err)
	}
	return value, nil
}
func stringField(value *structpb.Struct, key string) string {
	if value == nil {
		return ""
	}
	field := value.GetFields()[key]
	if field == nil {
		return ""
	}
	return field.GetStringValue()
}
func numberField(value *structpb.Struct, key string) float64 {
	if value == nil {
		return 0
	}
	field := value.GetFields()[key]
	if field == nil {
		return 0
	}
	if field.GetKind() != nil {
		return field.GetNumberValue()
	}
	parsed, _ := strconv.ParseFloat(strings.TrimSpace(field.GetStringValue()), 64)
	return parsed
}

type grpcCoordinator interface {
	Get(context.Context, *structpb.Struct) (*structpb.Struct, error)
	Put(context.Context, *structpb.Struct) (*structpb.Struct, error)
	Status(context.Context, *structpb.Struct) (*structpb.Struct, error)
	GrantLease(context.Context, *structpb.Struct) (*structpb.Struct, error)
	Watch(*structpb.Struct, grpc.ServerStream) error
}

func unaryHandler(method func(grpcCoordinator, context.Context, *structpb.Struct) (*structpb.Struct, error)) func(interface{}, context.Context, func(interface{}) error, grpc.UnaryServerInterceptor) (interface{}, error) {
	return func(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
		in := &structpb.Struct{}
		if err := dec(in); err != nil {
			return nil, err
		}
		service := srv.(grpcCoordinator)
		if interceptor == nil {
			return method(service, ctx, in)
		}
		info := &grpc.UnaryServerInfo{Server: srv, FullMethod: grpcServiceName}
		handler := func(ctx context.Context, req interface{}) (interface{}, error) {
			return method(service, ctx, req.(*structpb.Struct))
		}
		return interceptor(ctx, in, info, handler)
	}
}
func getMethod(s grpcCoordinator, ctx context.Context, r *structpb.Struct) (*structpb.Struct, error) {
	return s.Get(ctx, r)
}
func putMethod(s grpcCoordinator, ctx context.Context, r *structpb.Struct) (*structpb.Struct, error) {
	return s.Put(ctx, r)
}
func statusMethod(s grpcCoordinator, ctx context.Context, r *structpb.Struct) (*structpb.Struct, error) {
	return s.Status(ctx, r)
}
func leaseMethod(s grpcCoordinator, ctx context.Context, r *structpb.Struct) (*structpb.Struct, error) {
	return s.GrantLease(ctx, r)
}
func watchHandler(srv interface{}, stream grpc.ServerStream) error {
	in := &structpb.Struct{}
	if err := stream.RecvMsg(in); err != nil {
		return err
	}
	return srv.(grpcCoordinator).Watch(in, stream)
}

var grpcServiceDesc = grpc.ServiceDesc{ServiceName: grpcServiceName, HandlerType: (*grpcCoordinator)(nil), Methods: []grpc.MethodDesc{{MethodName: "Get", Handler: unaryHandler(getMethod)}, {MethodName: "Put", Handler: unaryHandler(putMethod)}, {MethodName: "Status", Handler: unaryHandler(statusMethod)}, {MethodName: "GrantLease", Handler: unaryHandler(leaseMethod)}}, Streams: []grpc.StreamDesc{{StreamName: "Watch", Handler: watchHandler, ServerStreams: true}}, Metadata: "api/coordinator.proto"}

var _ = fmt.Sprintf
