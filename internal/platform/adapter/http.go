package adapter

import (
	"context"
	"encoding/json"
	"fmt"
	ca "github.com/enterprise-labs/raft-mvcc-coordinator/internal/consensus/application"
	cd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/consensus/domain"
	led "github.com/enterprise-labs/raft-mvcc-coordinator/internal/lease/domain"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/domain"
	app "github.com/enterprise-labs/raft-mvcc-coordinator/internal/platform/application"
	pi "github.com/enterprise-labs/raft-mvcc-coordinator/internal/platform/infrastructure"
	sa "github.com/enterprise-labs/raft-mvcc-coordinator/internal/snapshot/application"
	ta "github.com/enterprise-labs/raft-mvcc-coordinator/internal/transaction/application"
	td "github.com/enterprise-labs/raft-mvcc-coordinator/internal/transaction/domain"
	wd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/watch/domain"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"
)

type Server struct {
	raft        *ca.Raft
	store       *md.Store
	watches     *wd.Hub
	leases      *led.Manager
	metrics     *pi.Metrics
	limiter     *app.Bucket
	token       string
	logger      *slog.Logger
	requestID   uint64
	fault       atomic.Bool
	snapshots   *sa.Manager
	idempotency *ta.Service
}

func NewServer(raft *ca.Raft, store *md.Store, watches *wd.Hub, leases *led.Manager, metrics *pi.Metrics, token string, logger *slog.Logger, snapshots *sa.Manager, idempotency *ta.Service) *Server {
	return &Server{raft: raft, store: store, watches: watches, leases: leases, metrics: metrics, limiter: app.NewBucket(100, 100), token: token, logger: logger, snapshots: snapshots, idempotency: idempotency}
}
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.health)
	mux.HandleFunc("/readyz", s.ready)
	mux.HandleFunc("/metrics", s.metricsHandler)
	mux.HandleFunc("/v1/kv/get", s.get)
	mux.HandleFunc("/v1/kv/range", s.rangeGet)
	mux.HandleFunc("/v1/kv/put", s.put)
	mux.HandleFunc("/v1/kv/delete", s.del)
	mux.HandleFunc("/v1/kv/txn", s.txn)
	mux.HandleFunc("/v1/watch", s.watch)
	mux.HandleFunc("/v1/lease/grant", s.grant)
	mux.HandleFunc("/v1/lease/keepalive", s.keepalive)
	mux.HandleFunc("/v1/lease/revoke", s.revoke)
	mux.HandleFunc("/v1/lease/list", s.leaseList)
	mux.HandleFunc("/v1/status", s.status)
	mux.HandleFunc("/v1/raft/request-vote", s.vote)
	mux.HandleFunc("/v1/raft/append", s.append)
	mux.HandleFunc("/v1/raft/transfer", s.transfer)
	mux.HandleFunc("/v1/fault", s.faultInject)
	mux.HandleFunc("/v1/snapshots", s.snapshotHandler)
	return s.middleware(mux)
}
func (s *Server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.metrics.Request()
		s.requestID++
		id := s.requestID
		w.Header().Set("X-Request-ID", fmt.Sprintf("req-%d", id))
		if r.URL.Path != "/healthz" && r.URL.Path != "/readyz" && r.URL.Path != "/metrics" && s.token != "" && r.Header.Get("Authorization") != "Bearer "+s.token {
			writeErr(w, http.StatusUnauthorized, "authentication required")
			return
		}
		if r.URL.Path != "/healthz" && r.URL.Path != "/readyz" && r.URL.Path != "/metrics" && !s.limiter.Allow() {
			writeErr(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		defer func() {
			if v := recover(); v != nil {
				writeErr(w, 500, "internal panic")
			}
		}()
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]interface{}{"status": "ok", "node": s.raft.Status().NodeID})
}
func (s *Server) ready(w http.ResponseWriter, _ *http.Request) {
	st := s.raft.Status()
	if st.State == cd.Leader || st.LeaderID != "" {
		writeJSON(w, 200, st)
		return
	}
	writeJSON(w, 503, st)
}
func (s *Server) metricsHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	io.WriteString(w, s.metrics.Prometheus())
}

type keyReq struct {
	Key      string `json:"key"`
	Revision uint64 `json:"revision"`
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	var req keyReq
	if !decode(w, r, &req) {
		return
	}
	v, err := s.store.Get(r.Context(), req.Key, req.Revision)
	if err != nil {
		writeErr(w, 404, err.Error())
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) rangeGet(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Prefix   string `json:"prefix"`
		Revision uint64 `json:"revision"`
	}
	if !decode(w, r, &req) {
		return
	}
	v, err := s.store.Range(r.Context(), req.Prefix, req.Revision)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]interface{}{"revision": s.store.CurrentRevision(), "items": v})
}

type putReq struct {
	Key            string `json:"key"`
	Value          string `json:"value"`
	IdempotencyKey string `json:"idempotency_key"`
	LeaseID        int64  `json:"lease_id"`
}

func (s *Server) put(w http.ResponseWriter, r *http.Request) {
	var req putReq
	if !decode(w, r, &req) {
		return
	}
	if req.IdempotencyKey == "" {
		writeErr(w, 400, "idempotency_key is required")
		return
	}
	body, _ := json.Marshal(req)
	old, replayed, err := s.idempotency.Begin(r.Context(), req.IdempotencyKey, body)
	if err == td.ErrConflict {
		writeErr(w, 409, err.Error())
		return
	}
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	if replayed {
		writeJSON(w, 200, map[string]interface{}{"index": old.Index, "revision": old.Revision, "replayed": true})
		return
	}
	data, _ := json.Marshal(md.Operation{Type: "put", Key: req.Key, Value: []byte(req.Value), LeaseID: req.LeaseID})
	entry, err := s.raft.Propose(r.Context(), "kv", data)
	if err != nil {
		writeErr(w, 409, err.Error())
		return
	}
	if req.LeaseID != 0 {
		_ = s.leases.Attach(req.LeaseID, req.Key)
	}
	s.metrics.Write()
	_ = s.idempotency.Complete(r.Context(), req.IdempotencyKey, body, s.store.CurrentRevision(), entry.Index)
	writeJSON(w, 200, map[string]interface{}{"index": entry.Index, "revision": s.store.CurrentRevision()})
}
func (s *Server) del(w http.ResponseWriter, r *http.Request) {
	var req struct{ Key, IdempotencyKey string }
	if !decode(w, r, &req) {
		return
	}
	if req.IdempotencyKey == "" {
		writeErr(w, 400, "idempotency_key is required")
		return
	}
	data, _ := json.Marshal(md.Operation{Type: "delete", Key: req.Key})
	entry, err := s.raft.Propose(r.Context(), "kv", data)
	if err != nil {
		writeErr(w, 409, err.Error())
		return
	}
	s.metrics.Write()
	writeJSON(w, 200, map[string]interface{}{"index": entry.Index, "revision": s.store.CurrentRevision()})
}
func (s *Server) txn(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Txn struct {
			If   []md.Compare `json:"if"`
			Then []struct {
				Type    string `json:"type"`
				Key     string `json:"key"`
				Value   string `json:"value"`
				LeaseID int64  `json:"lease_id"`
			} `json:"then"`
			Else []struct {
				Type    string `json:"type"`
				Key     string `json:"key"`
				Value   string `json:"value"`
				LeaseID int64  `json:"lease_id"`
			} `json:"else"`
		} `json:"txn"`
		IdempotencyKey string `json:"idempotency_key"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.IdempotencyKey == "" {
		writeErr(w, 400, "idempotency_key is required")
		return
	}
	txn := md.Txn{If: req.Txn.If}
	for _, operation := range req.Txn.Then {
		txn.Then = append(txn.Then, md.Operation{Type: operation.Type, Key: operation.Key, Value: []byte(operation.Value), LeaseID: operation.LeaseID})
	}
	for _, operation := range req.Txn.Else {
		txn.Else = append(txn.Else, md.Operation{Type: operation.Type, Key: operation.Key, Value: []byte(operation.Value), LeaseID: operation.LeaseID})
	}
	body, _ := json.Marshal(req)
	old, replayed, err := s.idempotency.Begin(r.Context(), req.IdempotencyKey, body)
	if err != nil {
		writeErr(w, 409, err.Error())
		return
	}
	if replayed {
		writeJSON(w, 200, map[string]interface{}{"revision": old.Revision, "index": old.Index, "replayed": true})
		return
	}
	data, _ := json.Marshal(map[string]interface{}{"id": req.IdempotencyKey, "txn": txn})
	entry, err := s.raft.Propose(r.Context(), "txn", data)
	if err != nil {
		writeErr(w, 409, err.Error())
		return
	}
	ok, _ := s.store.TxnResult(req.IdempotencyKey)
	rev := s.store.CurrentRevision()
	_ = s.idempotency.Complete(r.Context(), req.IdempotencyKey, body, rev, entry.Index)
	writeJSON(w, 200, map[string]interface{}{"revision": rev, "index": entry.Index, "succeeded": ok})
}
func (s *Server) watch(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	cursor, _ := strconv.ParseUint(r.URL.Query().Get("cursor"), 10, 64)
	sub, err := s.watches.Watch(r.Context(), prefix, cursor)
	if err != nil {
		writeErr(w, 400, err.Error())
		return
	}
	defer s.watches.Close(sub)
	w.Header().Set("Content-Type", "application/x-ndjson")
	flusher, _ := w.(http.Flusher)
	for {
		select {
		case <-r.Context().Done():
			return
		case <-sub.Done:
			return
		case e, ok := <-sub.C:
			if !ok {
				return
			}
			b, _ := json.Marshal(e)
			fmt.Fprintf(w, "%s\n", b)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
}
func (s *Server) grant(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TTL int64 `json:"ttl"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.TTL <= 0 {
		writeErr(w, 400, "ttl must be positive")
		return
	}
	l, err := s.leases.Grant(r.Context(), time.Duration(req.TTL)*time.Second)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, l)
}
func (s *Server) keepalive(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID int64 `json:"id"`
	}
	if !decode(w, r, &req) {
		return
	}
	l, err := s.leases.KeepAlive(r.Context(), req.ID)
	if err != nil {
		writeErr(w, 404, "lease not found")
		return
	}
	writeJSON(w, 200, l)
}
func (s *Server) revoke(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID int64 `json:"id"`
	}
	if !decode(w, r, &req) {
		return
	}
	operations, err := s.leases.RevokeOperations(r.Context(), req.ID)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	indices := []uint64{}
	for _, operation := range operations {
		data, _ := json.Marshal(operation)
		entry, err := s.raft.Propose(r.Context(), "kv", data)
		if err != nil {
			writeErr(w, 409, err.Error())
			return
		}
		indices = append(indices, entry.Index)
	}
	writeJSON(w, 200, map[string]interface{}{"deleted": len(operations), "indices": indices})
}
func (s *Server) leaseList(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, s.leases.List())
}
func (s *Server) status(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, s.raft.Status()) }
func (s *Server) vote(w http.ResponseWriter, r *http.Request) {
	var req cd.VoteRequest
	if !decode(w, r, &req) {
		return
	}
	writeJSON(w, 200, s.raft.HandleVote(req))
}
func (s *Server) append(w http.ResponseWriter, r *http.Request) {
	var req cd.AppendRequest
	if !decode(w, r, &req) {
		return
	}
	writeJSON(w, 200, s.raft.HandleAppend(req))
}
func (s *Server) transfer(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Target string `json:"target"`
	}
	if !decode(w, r, &req) {
		return
	}
	if err := s.raft.Transfer(req.Target); err != nil {
		writeErr(w, 409, err.Error())
		return
	}
	writeJSON(w, 200, map[string]string{"status": "transferring", "target": req.Target})
}
func (s *Server) faultInject(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Enabled bool `json:"enabled"`
	}
	if !decode(w, r, &req) {
		return
	}
	s.fault.Store(req.Enabled)
	writeJSON(w, 200, map[string]bool{"enabled": req.Enabled})
}
func (s *Server) snapshotHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		items, err := s.snapshots.List(r.Context())
		if err != nil {
			writeErr(w, 500, err.Error())
			return
		}
		writeJSON(w, 200, items)
	case http.MethodPost:
		st := s.raft.Status()
		meta, err := s.snapshots.Create(r.Context(), st.CommitIndex, st.Term)
		if err != nil {
			writeErr(w, 500, err.Error())
			return
		}
		writeJSON(w, 201, meta)
	case http.MethodPut:
		var req struct {
			ID string `json:"id"`
		}
		if !decode(w, r, &req) {
			return
		}
		result, err := s.snapshots.Install(r.Context(), req.ID)
		if err != nil {
			writeErr(w, 422, err.Error())
			return
		}
		writeJSON(w, 200, result)
	default:
		writeErr(w, 405, "method not allowed")
	}
}
func decode(w http.ResponseWriter, r *http.Request, v interface{}) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		writeErr(w, 400, "invalid JSON: "+err.Error())
		return false
	}
	return true
}
func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
