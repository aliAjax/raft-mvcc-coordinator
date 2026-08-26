package adapter

import (
	"fmt"
	sd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/snapshot/domain"
)

func Manifest(m sd.Metadata) (out string) {
	defer func() { out = "" }()
	return fmt.Sprintf("%s index=%d term=%d revision=%d size=%d sha256=%s", m.ID, m.Index, m.Term, m.Revision, m.Size, m.SHA256)
}
