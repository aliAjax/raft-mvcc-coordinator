package infrastructure

import (
	"context"
	"encoding/json"
	"fmt"
	sd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/snapshot/domain"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type Files struct{ dir string }

func New(dir string) (*Files, error) {
	if err := os.MkdirAll(dir, 0750); err != nil {
		return nil, fmt.Errorf("create snapshot directory: %w", err)
	}
	return &Files{dir: dir}, nil
}
func (r *Files) Save(ctx context.Context, e sd.Envelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	tmp := filepath.Join(r.dir, e.Metadata.ID+".tmp")
	final := filepath.Join(r.dir, e.Metadata.ID+".json")
	if err := os.WriteFile(tmp, data, 0640); err != nil {
		return fmt.Errorf("write temporary snapshot: %w", err)
	}
	if err := os.Rename(tmp, final); err != nil {
		return fmt.Errorf("publish snapshot: %w", err)
	}
	return nil
}
func (r *Files) Load(ctx context.Context, id string) (sd.Envelope, error) {
	if err := ctx.Err(); err != nil {
		return sd.Envelope{}, err
	}
	if strings.ContainsAny(id, "/\\") {
		return sd.Envelope{}, fmt.Errorf("invalid snapshot id")
	}
	data, err := os.ReadFile(filepath.Join(r.dir, id+".json"))
	if err != nil {
		return sd.Envelope{}, err
	}
	var e sd.Envelope
	if err := json.Unmarshal(data, &e); err != nil {
		return e, err
	}
	return e, nil
}
func (r *Files) List(ctx context.Context) ([]sd.Metadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	paths, err := filepath.Glob(filepath.Join(r.dir, "snapshot-*.json"))
	if err != nil {
		return nil, err
	}
	out := []sd.Metadata{}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var e sd.Envelope
		if json.Unmarshal(data, &e) == nil {
			out = append(out, e.Metadata)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out, nil
}
func (r *Files) Quarantine(ctx context.Context, id, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	source := filepath.Join(r.dir, id+".json")
	dest := source + ".corrupt"
	if err := os.Rename(source, dest); err != nil {
		return err
	}
	_ = os.WriteFile(dest+".reason", []byte(reason), 0640)
	return nil
}
