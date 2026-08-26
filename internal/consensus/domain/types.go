package domain

import (
	ld "github.com/enterprise-labs/raft-mvcc-coordinator/internal/logstore/domain"
	"time"
)

type State string

const (
	Follower  State = "follower"
	Candidate State = "candidate"
	Leader    State = "leader"
)

var allowedTransitions = map[State]map[State]bool{
	Follower: {
		Candidate: true,
	},
	Candidate: {},
	Leader: {
		Follower: true,
	},
}

type Status struct {
	NodeID      string    `json:"node_id"`
	State       State     `json:"state"`
	Term        uint64    `json:"term"`
	LeaderID    string    `json:"leader_id"`
	CommitIndex uint64    `json:"commit_index"`
	LastApplied uint64    `json:"last_applied"`
	LastContact time.Time `json:"last_contact"`
}
type VoteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
	PreVote      bool   `json:"pre_vote"`
}
type VoteResponse struct {
	Term    uint64 `json:"term"`
	Granted bool   `json:"granted"`
}
type AppendRequest struct {
	Term         uint64    `json:"term"`
	LeaderID     string    `json:"leader_id"`
	PrevLogIndex uint64    `json:"prev_log_index"`
	PrevLogTerm  uint64    `json:"prev_log_term"`
	LeaderCommit uint64    `json:"leader_commit"`
	Entry        *ld.Entry `json:"entry,omitempty"`
}
type AppendResponse struct {
	Term       uint64 `json:"term"`
	Success    bool   `json:"success"`
	MatchIndex uint64 `json:"match_index"`
}

func TransitionAllowed(from, to State) bool {
	if from == to {
		return true
	}
	targets, ok := allowedTransitions[from]
	if !ok {
		return false
	}
	allowed, ok := targets[to]
	return ok && allowed
}

func ValidState(s State) bool {
	switch s {
	case Follower, Leader:
		return true
	default:
		return false
	}
}
