package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	cd "github.com/enterprise-labs/raft-mvcc-coordinator/internal/consensus/domain"
	"net/http"
	"strings"
)

type HTTPTransport struct {
	client *http.Client
	token  string
	peers  map[string]string
}

func New(token string, peers map[string]string) *HTTPTransport {
	copyPeers := make(map[string]string, len(peers))
	for id, address := range peers {
		copyPeers[id] = address
	}
	return &HTTPTransport{client: &http.Client{}, token: token, peers: copyPeers}
}
func (t *HTTPTransport) call(ctx context.Context, base, path string, in, out interface{}) error {
	b, _ := json.Marshal(in)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, strings.TrimRight(base, "/")+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if t.token != "" {
		req.Header.Set("Authorization", "Bearer "+t.token)
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("peer returned %s", resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
func (t *HTTPTransport) RequestVote(ctx context.Context, peer string, r cd.VoteRequest) (cd.VoteResponse, error) {
	var out cd.VoteResponse
	base, ok := t.peers[peer]
	if !ok {
		return out, fmt.Errorf("unknown peer %s", peer)
	}
	err := t.call(ctx, base, "/v1/raft/request-vote", r, &out)
	return out, err
}
func (t *HTTPTransport) AppendEntries(ctx context.Context, peer string, r cd.AppendRequest) (cd.AppendResponse, error) {
	var out cd.AppendResponse
	base, ok := t.peers[peer]
	if !ok {
		return out, fmt.Errorf("unknown peer %s", peer)
	}
	err := t.call(ctx, base, "/v1/raft/append", r, &out)
	return out, err
}
