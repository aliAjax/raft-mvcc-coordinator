package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	ca "github.com/enterprise-labs/raft-mvcc-coordinator/internal/consensus/application"
	led "github.com/enterprise-labs/raft-mvcc-coordinator/internal/lease/domain"
	li "github.com/enterprise-labs/raft-mvcc-coordinator/internal/logstore/infrastructure"
	ma "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/application"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/domain"
	pa "github.com/enterprise-labs/raft-mvcc-coordinator/internal/platform/adapter"
	pi "github.com/enterprise-labs/raft-mvcc-coordinator/internal/platform/infrastructure"
	sa "github.com/enterprise-labs/raft-mvcc-coordinator/internal/snapshot/application"
	si "github.com/enterprise-labs/raft-mvcc-coordinator/internal/snapshot/infrastructure"
	ta2 "github.com/enterprise-labs/raft-mvcc-coordinator/internal/transaction/application"
	td "github.com/enterprise-labs/raft-mvcc-coordinator/internal/transaction/domain"
	ta "github.com/enterprise-labs/raft-mvcc-coordinator/internal/transport/adapter"
	wd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/watch/domain"
	"google.golang.org/grpc"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", "configs/local.yaml", "configuration file")
	flag.Parse()
	if err := run(*configPath); err != nil {
		slog.Error("server stopped", "error", err)
		os.Exit(1)
	}
}
func run(path string) error {
	cfg, err := pi.Load(path)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	wal, err := li.Open(filepath.Join(cfg.DataDir, "wal"), cfg.WALSegmentBytes, cfg.Fsync)
	if err != nil {
		return fmt.Errorf("open WAL: %w", err)
	}
	defer wal.Close()
	store := md.New()
	hub := wd.New()
	applier := ma.New(store, hub)
	entries, err := wal.Entries(context.Background(), 1)
	if err != nil {
		return fmt.Errorf("read WAL for recovery: %w", err)
	}
	for _, entry := range entries {
		if err := applier.Apply(context.Background(), entry); err != nil {
			return fmt.Errorf("replay WAL entry %d: %w", entry.Index, err)
		}
	}
	transport := ta.New(cfg.Token, cfg.Peers)
	raft := ca.New(cfg.NodeID, cfg.Peers, cfg.ElectionTimeout, cfg.HeartbeatInterval, wal, transport, applier.Apply)
	leases := led.New(store)
	metrics := &pi.Metrics{}
	snapshotFiles, err := si.New(filepath.Join(cfg.DataDir, "snapshots"))
	if err != nil {
		return err
	}
	snapshots := sa.New(store, snapshotFiles)
	idempotency := ta2.New(td.NewMemoryRepository())
	api := pa.NewServer(raft, store, hub, leases, metrics, cfg.Token, logger, snapshots, idempotency)
	server := &http.Server{Addr: cfg.Listen, Handler: api.Handler(), ReadHeaderTimeout: 3 * time.Second, IdleTimeout: 30 * time.Second}
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(pa.UnaryAuthInterceptor(cfg.Token)), grpc.StreamInterceptor(pa.StreamAuthInterceptor(cfg.Token)))
	pa.RegisterGRPC(grpcServer, pa.NewGRPCService(api))
	grpcListener, err := net.Listen("tcp", cfg.GRPCListen)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	errs := make(chan error, 2)
	raft.Start()
	defer raft.Stop()
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for range ticker.C {
			for _, operation := range leases.ExpiredOperations(context.Background()) {
				data, _ := json.Marshal(operation)
				if _, err := raft.Propose(context.Background(), "kv", data); err != nil {
					logger.Warn("lease expiry proposal failed", "key", operation.Key, "error", err)
				}
			}
		}
	}()
	go func() {
		logger.Info("gRPC listening", "address", cfg.GRPCListen)
		if err := grpcServer.Serve(grpcListener); err != nil {
			errs <- err
		}
	}()
	go func() {
		logger.Info("listening", "address", cfg.Listen, "node", cfg.NodeID)
		errs <- server.ListenAndServe()
	}()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	select {
	case sig := <-signals:
		logger.Info("shutdown requested", "signal", sig.String())
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		grpcServer.GracefulStop()
		_ = grpcListener.Close()
		return server.Shutdown(ctx)
	case err := <-errs:
		if err == http.ErrServerClosed {
			return nil
		}
		return err
	}
}
