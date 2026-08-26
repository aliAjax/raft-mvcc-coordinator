package adapter

import (
	"testing"

	cd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/consensus/domain"
)

func TestStatusSummaryAllStates(t *testing.T) {
	cases := []struct {
		name   string
		status cd.Status
		want   string
	}{
		{
			name:   "follower",
			status: cd.Status{NodeID: "node-1", State: cd.Follower, Term: 7, LeaderID: "leader-1", CommitIndex: 3, LastApplied: 2},
			want:   "node=node-1 state=follower term=7 leader=leader-1 commit=3 applied=2",
		},
		{
			name:   "candidate",
			status: cd.Status{NodeID: "node-1", State: cd.Candidate, Term: 8, LeaderID: "", CommitIndex: 3, LastApplied: 2},
			want:   "node=node-1 state=candidate term=8 leader= commit=3 applied=2",
		},
		{
			name:   "leader",
			status: cd.Status{NodeID: "node-1", State: cd.Leader, Term: 8, LeaderID: "node-1", CommitIndex: 4, LastApplied: 4},
			want:   "node=node-1 state=leader term=8 leader=node-1 commit=4 applied=4",
		},
	}

	for _, tc := range cases {
		if got := Summary(tc.status); got != tc.want {
			t.Fatalf("%s summary = %q, want %q", tc.name, got, tc.want)
		}
	}
}
