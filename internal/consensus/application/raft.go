package application

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	cd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/consensus/domain"
	ld "github.com/enterprise-labs/raft-mvcc-coordinator/internal/logstore/domain"
)

var ErrNotLeader = errors.New("not raft leader")

type Transport interface {
	RequestVote(context.Context, string, cd.VoteRequest) (cd.VoteResponse, error)
	AppendEntries(context.Context, string, cd.AppendRequest) (cd.AppendResponse, error)
}
type ApplyFunc func(context.Context, ld.Entry) error

type Raft struct {
	mu          sync.RWMutex
	id          string
	peers       map[string]string
	state       cd.State
	term        uint64
	votedFor    string
	leader      string
	commit      uint64
	applied     uint64
	lastContact time.Time
	election    time.Duration
	heartbeat   time.Duration
	wal         ld.WAL
	transport   Transport
	apply       ApplyFunc
	stop        chan struct{}
	stopped     chan struct{}
}

func New(id string, peers map[string]string, election, heartbeat time.Duration, wal ld.WAL, transport Transport, apply ApplyFunc) *Raft {
	last := wal.LastIndex()
	term := uint64(0)
	if entries, err := wal.Entries(context.Background(), last); err == nil && len(entries) > 0 {
		term = entries[len(entries)-1].Term
	}
	r := &Raft{id: id, peers: peers, state: cd.Follower, term: term, commit: last, applied: last, election: election, heartbeat: heartbeat, wal: wal, transport: transport, apply: apply, lastContact: time.Now(), stop: make(chan struct{}), stopped: make(chan struct{})}
	if len(peers) == 0 {
		r.state = cd.Leader
		if r.term == 0 {
			r.term = 1
		}
		r.leader = id
	}
	return r
}
func (r *Raft) Start() { go r.loop() }
func (r *Raft) Stop() {
	select {
	case <-r.stop:
	default:
		close(r.stop)
	}
	<-r.stopped
}
func (r *Raft) loop() {
	defer close(r.stopped)
	jitter := func() time.Duration { return r.election + time.Duration(rand.Int63n(int64(r.election/2+1))) }
	timer := time.NewTimer(jitter())
	tick := time.NewTicker(r.heartbeat)
	defer timer.Stop()
	defer tick.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-timer.C:
			r.mu.RLock()
			elapsed := time.Since(r.lastContact)
			state := r.state
			r.mu.RUnlock()
			if state != cd.Leader && elapsed >= r.election {
				r.campaign()
			}
			timer.Reset(jitter())
		case <-tick.C:
			r.mu.RLock()
			leader := r.state == cd.Leader
			r.mu.RUnlock()
			if leader {
				r.broadcastHeartbeat()
			}
		}
	}
}
func (r *Raft) campaign() {
	r.mu.Lock()
	next := r.term + 1
	last := r.wal.LastIndex()
	r.mu.Unlock()
	votes := 1
	ctx, cancel := context.WithTimeout(context.Background(), r.election/2)
	defer cancel()
	for id := range r.peers {
		resp, err := r.transport.RequestVote(ctx, id, cd.VoteRequest{Term: next, CandidateID: r.id, LastLogIndex: last, PreVote: true})
		if err == nil && resp.Granted {
			votes++
		}
	}
	if votes <= len(r.peers)/2 {
		return
	}
	r.mu.Lock()
	r.term = next
	r.state = cd.Candidate
	r.votedFor = r.id
	r.mu.Unlock()
	votes = 1
	for id := range r.peers {
		resp, err := r.transport.RequestVote(ctx, id, cd.VoteRequest{Term: next, CandidateID: r.id, LastLogIndex: last})
		if err == nil && resp.Granted {
			votes++
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if votes > len(r.peers)/2 && r.term == next {
		r.state = cd.Leader
		r.leader = r.id
		r.lastContact = time.Now()
	}
}
func (r *Raft) broadcastHeartbeat() {
	r.mu.RLock()
	req := cd.AppendRequest{Term: r.term, LeaderID: r.id, PrevLogIndex: r.wal.LastIndex(), LeaderCommit: r.commit}
	r.mu.RUnlock()
	for id := range r.peers {
		go r.replicatePeer(id, req)
	}
}
func (r *Raft) replicatePeer(peer string, heartbeat cd.AppendRequest) {
	ctx, cancel := context.WithTimeout(context.Background(), r.election)
	defer cancel()
	resp, err := r.transport.AppendEntries(ctx, peer, heartbeat)
	if err != nil {
		return
	}
	if resp.Term > heartbeat.Term {
		r.mu.Lock()
		r.term = resp.Term
		r.state = cd.Follower
		r.leader = ""
		r.mu.Unlock()
		return
	}
	entries, err := r.wal.Entries(ctx, resp.MatchIndex+1)
	if err != nil {
		return
	}
	for _, entry := range entries {
		request := cd.AppendRequest{Term: heartbeat.Term, LeaderID: r.id, PrevLogIndex: entry.Index - 1, LeaderCommit: entry.Index, Entry: &entry}
		response, err := r.transport.AppendEntries(ctx, peer, request)
		if err != nil || !response.Success {
			return
		}
	}
}
func (r *Raft) Propose(ctx context.Context, typ string, data []byte) (ld.Entry, error) {
	r.mu.Lock()
	if r.state != cd.Leader {
		leader := r.leader
		r.mu.Unlock()
		return ld.Entry{}, fmt.Errorf("%w: leader=%s", ErrNotLeader, leader)
	}
	entry := ld.Entry{Index: r.wal.LastIndex() + 1, Term: r.term, Type: typ, Data: data}
	r.mu.Unlock()
	if err := r.wal.Append(ctx, entry); err != nil {
		return entry, fmt.Errorf("persist proposal: %w", err)
	}
	acks := 1
	r.mu.RLock()
	req := cd.AppendRequest{Term: r.term, LeaderID: r.id, PrevLogIndex: entry.Index - 1, LeaderCommit: entry.Index, Entry: &entry}
	r.mu.RUnlock()
	for id := range r.peers {
		resp, err := r.transport.AppendEntries(ctx, id, req)
		if err == nil && resp.Success {
			acks++
		}
	}
	if acks <= len(r.peers)/2 {
		return entry, fmt.Errorf("proposal lacks quorum: %d acknowledgements", acks)
	}
	r.mu.Lock()
	r.commit = entry.Index
	r.mu.Unlock()
	if err := r.apply(ctx, entry); err != nil {
		return entry, fmt.Errorf("apply committed entry: %w", err)
	}
	r.mu.Lock()
	r.applied = entry.Index
	r.mu.Unlock()
	return entry, nil
}
func (r *Raft) HandleVote(req cd.VoteRequest) cd.VoteResponse {
	r.mu.Lock()
	defer r.mu.Unlock()
	if req.Term < r.term {
		return cd.VoteResponse{Term: r.term}
	}
	upToDate := req.LastLogIndex >= r.wal.LastIndex()
	if req.PreVote {
		return cd.VoteResponse{Term: r.term, Granted: upToDate}
	}
	if req.Term > r.term {
		r.term = req.Term
		r.votedFor = ""
		r.state = cd.Follower
	}
	granted := upToDate && (r.votedFor == "" || r.votedFor == req.CandidateID)
	if granted {
		r.votedFor = req.CandidateID
		r.lastContact = time.Now()
	}
	return cd.VoteResponse{Term: r.term, Granted: granted}
}
func (r *Raft) HandleAppend(req cd.AppendRequest) cd.AppendResponse {
	r.mu.Lock()
	if req.Term < r.term {
		r.mu.Unlock()
		return cd.AppendResponse{Term: r.term}
	}
	r.term = req.Term
	r.state = cd.Follower
	r.leader = req.LeaderID
	r.lastContact = time.Now()
	term := r.term
	r.mu.Unlock()
	if req.PrevLogIndex > r.wal.LastIndex() {
		return cd.AppendResponse{Term: term, Success: false, MatchIndex: r.wal.LastIndex()}
	}
	if req.Entry != nil && req.Entry.Index > r.wal.LastIndex() {
		if req.PrevLogIndex != r.wal.LastIndex() {
			return cd.AppendResponse{Term: term, MatchIndex: r.wal.LastIndex()}
		}
		if err := r.wal.Append(context.Background(), *req.Entry); err != nil {
			return cd.AppendResponse{Term: term, MatchIndex: r.wal.LastIndex()}
		}
		if req.LeaderCommit >= req.Entry.Index {
			if err := r.apply(context.Background(), *req.Entry); err != nil {
				return cd.AppendResponse{Term: term, MatchIndex: r.wal.LastIndex()}
			}
			r.mu.Lock()
			r.applied = req.Entry.Index
			r.mu.Unlock()
		}
	}
	r.mu.Lock()
	if req.LeaderCommit > r.commit {
		r.commit = req.LeaderCommit
	}
	r.mu.Unlock()
	return cd.AppendResponse{Term: term, Success: true, MatchIndex: r.wal.LastIndex()}
}
func (r *Raft) Status() cd.Status {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return cd.Status{NodeID: r.id, State: r.state, Term: r.term, LeaderID: r.leader, CommitIndex: r.commit, LastApplied: r.applied, LastContact: r.lastContact}
}
func (r *Raft) Transfer(target string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state != cd.Leader {
		return ErrNotLeader
	}
	if _, ok := r.peers[target]; !ok {
		return fmt.Errorf("unknown transfer target %s", target)
	}
	r.state = cd.Follower
	r.leader = target
	r.lastContact = time.Now()
	return nil
}
