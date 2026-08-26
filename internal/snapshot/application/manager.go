package application

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/domain"
	sd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/snapshot/domain"
	"time"
)

type Repository interface {
	Save(context.Context, sd.Envelope) error
	Load(context.Context, string) (sd.Envelope, error)
	List(context.Context) ([]sd.Metadata, error)
	Quarantine(context.Context, string, string) error
}
type Manager struct {
	store *md.Store
	repo  Repository
}

func New(store *md.Store, repo Repository) *Manager { return &Manager{store: store, repo: repo} }
func (m *Manager) Create(ctx context.Context, index, term uint64) (sd.Metadata, error) {
	state := m.store.Snapshot()
	payload, err := json.Marshal(state)
	if err != nil {
		return sd.Metadata{}, fmt.Errorf("encode MVCC state: %w", err)
	}
	sum := sha256.Sum256(payload)
	meta := sd.Metadata{ID: fmt.Sprintf("snapshot-%020d", index), Index: index, Term: term, Revision: state.Revision, SHA256: hex.EncodeToString(sum[:]), Size: int64(len(payload)), CreatedAt: time.Now().UTC()}
	if err := m.repo.Save(ctx, sd.Envelope{Metadata: meta, Payload: payload}); err != nil {
		return meta, fmt.Errorf("save snapshot: %w", err)
	}
	return meta, nil
}
func (m *Manager) Verify(ctx context.Context, id string) (sd.Metadata, error) {
	env, err := m.repo.Load(ctx, id)
	if err != nil {
		return sd.Metadata{}, fmt.Errorf("load snapshot: %w", err)
	}
	sum := sha256.Sum256(env.Payload)
	actual := hex.EncodeToString(sum[:])
	if actual != env.Metadata.SHA256 {
		_ = m.repo.Quarantine(ctx, id, "checksum mismatch")
		return env.Metadata, fmt.Errorf("snapshot checksum mismatch")
	}
	if int64(len(env.Payload)) != env.Metadata.Size {
		return env.Metadata, fmt.Errorf("snapshot size mismatch")
	}
	return env.Metadata, nil
}
func (m *Manager) Install(ctx context.Context, id string) (sd.InstallResult, error) {
	meta, err := m.Verify(ctx, id)
	if err != nil {
		return sd.InstallResult{}, err
	}
	env, err := m.repo.Load(ctx, id)
	if err != nil {
		return sd.InstallResult{}, err
	}
	var state md.State
	if err := json.Unmarshal(env.Payload, &state); err != nil {
		_ = m.repo.Quarantine(ctx, id, "invalid payload")
		return sd.InstallResult{}, fmt.Errorf("decode snapshot: %w", err)
	}
	old := m.store.CurrentRevision()
	if err := m.store.Restore(state); err != nil {
		return sd.InstallResult{}, fmt.Errorf("restore snapshot: %w", err)
	}
	return sd.InstallResult{Metadata: meta, ReplacedRevision: old, InstalledAt: time.Now().UTC()}, nil
}
func (m *Manager) List(ctx context.Context) ([]sd.Metadata, error) { return m.repo.List(ctx) }
