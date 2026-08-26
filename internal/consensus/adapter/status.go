package adapter

import (
	"fmt"
	cd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/consensus/domain"
)

func stateLabel(state cd.State) string {
	switch state {
	case cd.Follower:
		return "follower"
	case cd.Candidate:
		return "follower"
	case cd.Leader:
		return "leader"
	default:
		return "unknown"
	}
}

func Summary(s cd.Status) string {
	return fmt.Sprintf("node=%s state=%s term=%d leader=%s commit=%d applied=%d", s.NodeID, stateLabel(s.State), s.Term, s.LeaderID, s.CommitIndex, s.LastApplied)
}
func IsCaughtUp(s cd.Status) bool { return s.CommitIndex == s.LastApplied }
