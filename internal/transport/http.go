// Package transport carries Raft RPCs between real processes over HTTP + JSON.
package transport

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/devnabibia/Raft/internal/raft"
)

const (
	secretHeader = "X-Cluster-Secret"
	maxBody      = 64 << 20 // snapshots travel in one message
)

// HTTP implements raft.Transport. Peers maps node id -> "host:port".
type HTTP struct {
	Peers  map[uint64]string
	Secret string
	Client *http.Client
}

func NewHTTP(peers map[uint64]string, secret string) *HTTP {
	return &HTTP{Peers: peers, Secret: secret, Client: &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: 8, IdleConnTimeout: 60 * time.Second},
	}}
}

func post[Req, Resp any](h *HTTP, ctx context.Context, to uint64, path string, req *Req) (*Resp, error) {
	addr, ok := h.Peers[to]
	if !ok {
		return nil, fmt.Errorf("transport: unknown peer %d", to)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set(secretHeader, h.Secret)
	resp, err := h.Client.Do(hr)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("transport: peer %d answered %s: %s", to, resp.Status, bytes.TrimSpace(msg))
	}
	out := new(Resp)
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxBody)).Decode(out); err != nil {
		return nil, fmt.Errorf("transport: bad reply from peer %d: %w", to, err)
	}
	return out, nil
}

func (h *HTTP) RequestVote(ctx context.Context, to uint64, req *raft.RequestVoteReq) (*raft.RequestVoteResp, error) {
	return post[raft.RequestVoteReq, raft.RequestVoteResp](h, ctx, to, "/raft/vote", req)
}

func (h *HTTP) AppendEntries(ctx context.Context, to uint64, req *raft.AppendEntriesReq) (*raft.AppendEntriesResp, error) {
	return post[raft.AppendEntriesReq, raft.AppendEntriesResp](h, ctx, to, "/raft/append", req)
}

func (h *HTTP) InstallSnapshot(ctx context.Context, to uint64, req *raft.InstallSnapshotReq) (*raft.InstallSnapshotResp, error) {
	return post[raft.InstallSnapshotReq, raft.InstallSnapshotResp](h, ctx, to, "/raft/snapshot", req)
}

// Handler serves the three Raft RPCs for node n. Requests must carry the cluster secret.
func Handler(n *raft.Node, secret string) http.Handler {
	mux := http.NewServeMux()
	serve := func(path string, call func(w http.ResponseWriter, r *http.Request) (any, error)) {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			if subtle.ConstantTimeCompare([]byte(r.Header.Get(secretHeader)), []byte(secret)) != 1 {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, maxBody)
			resp, err := call(w, r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
		})
	}
	serve("/raft/vote", func(w http.ResponseWriter, r *http.Request) (any, error) {
		var req raft.RequestVoteReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			return nil, err
		}
		return n.HandleRequestVote(r.Context(), &req)
	})
	serve("/raft/append", func(w http.ResponseWriter, r *http.Request) (any, error) {
		var req raft.AppendEntriesReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			return nil, err
		}
		return n.HandleAppendEntries(r.Context(), &req)
	})
	serve("/raft/snapshot", func(w http.ResponseWriter, r *http.Request) (any, error) {
		var req raft.InstallSnapshotReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			return nil, err
		}
		return n.HandleInstallSnapshot(r.Context(), &req)
	})
	return mux
}
