// Package server turns a raft.Node plus the kv state machine into a database node
// with a typed API (Put/Get/CAS/...) and an HTTP front end.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/devnabibia/Raft/internal/kv"
	"github.com/devnabibia/Raft/internal/raft"
)

type Options struct {
	ID                uint64
	Peers             []uint64
	Dir               string // data directory (write-ahead log + snapshot)
	Transport         raft.Transport
	HeartbeatInterval time.Duration
	ElectionTimeout   time.Duration
	SnapshotThreshold int
	Logger            *slog.Logger
}

type Node struct {
	id    uint64
	raft  *raft.Node
	store *kv.Store
}

// Open recovers the node from disk (snapshot + log) and starts it.
func Open(o Options) (*Node, error) {
	wal, err := raft.OpenWAL(o.Dir)
	if err != nil {
		return nil, err
	}
	store := kv.NewStore()
	rn, err := raft.NewNode(raft.Config{
		ID: o.ID, Peers: o.Peers, HeartbeatInterval: o.HeartbeatInterval, ElectionTimeout: o.ElectionTimeout,
		SnapshotThreshold: o.SnapshotThreshold, Logger: o.Logger,
	}, wal, o.Transport, store)
	if err != nil {
		wal.Close()
		return nil, err
	}
	rn.Start()
	return &Node{id: o.ID, raft: rn, store: store}, nil
}

func (n *Node) ID() uint64          { return n.id }
func (n *Node) Raft() *raft.Node    { return n.raft }
func (n *Node) Store() *kv.Store    { return n.store }
func (n *Node) Status() raft.Status { return n.raft.Status() }
func (n *Node) Close() error        { return n.raft.Stop() }

// Session identifies a client's request for exactly-once execution. Retry a failed
// request with the SAME Session value; use a new Seq only for a new request.
type Session struct {
	ClientID string
	Seq      uint64
}

var ErrBadRequest = errors.New("bad request")

func (n *Node) exec(ctx context.Context, c kv.Command, s Session) (kv.Result, error) {
	c.ClientID, c.Seq = s.ClientID, s.Seq
	data, err := json.Marshal(c)
	if err != nil {
		return kv.Result{}, err
	}
	fut, err := n.raft.Propose(ctx, data)
	if err != nil {
		return kv.Result{}, err
	}
	v, err := fut.Wait(ctx)
	if err != nil {
		return kv.Result{}, err
	}
	res := v.(kv.Result)
	if res.Err != "" {
		return res, fmt.Errorf("%w: %s", ErrBadRequest, res.Err)
	}
	return res, nil
}

func (n *Node) Put(ctx context.Context, key, value string, s Session) error {
	_, err := n.exec(ctx, kv.Command{Op: kv.OpPut, Key: key, Value: value}, s)
	return err
}

// Delete reports whether the key existed.
func (n *Node) Delete(ctx context.Context, key string, s Session) (bool, error) {
	r, err := n.exec(ctx, kv.Command{Op: kv.OpDelete, Key: key}, s)
	return r.Found, err
}

// CAS sets key to value only if its current value equals *expect (or, when expect is
// nil, only if the key does not exist). It reports whether the swap happened.
func (n *Node) CAS(ctx context.Context, key string, expect *string, value string, s Session) (bool, error) {
	r, err := n.exec(ctx, kv.Command{Op: kv.OpCAS, Key: key, Expect: expect, Value: value}, s)
	return r.Swapped, err
}

// Incr atomically adds delta to the integer stored at key (missing = 0) and returns the new value.
func (n *Node) Incr(ctx context.Context, key string, delta int64, s Session) (int64, error) {
	r, err := n.exec(ctx, kv.Command{Op: kv.OpIncr, Key: key, Delta: delta}, s)
	return r.N, err
}

type ReadMode int

const (
	// Linearizable reads see every write that completed before the read began. They go
	// through the leader and cost one round of heartbeats.
	Linearizable ReadMode = iota
	// Stale reads answer from this node's local state: fast, from any node, but possibly behind.
	Stale
)

func (n *Node) Get(ctx context.Context, key string, mode ReadMode) (string, bool, error) {
	if mode == Linearizable {
		idx, err := n.raft.ReadIndex(ctx)
		if err != nil {
			return "", false, err
		}
		if err := n.raft.WaitApplied(ctx, idx); err != nil {
			return "", false, err
		}
	}
	v, ok := n.store.Get(key)
	return v, ok, nil
}
