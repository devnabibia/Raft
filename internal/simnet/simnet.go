// Package simnet is an in-memory network for tests and the demo. It can drop
// messages, delay them, and cut links or whole groups of nodes apart, which is
// how partitions are simulated. Every message is round-tripped through JSON,
// exactly as on the real HTTP transport, so serialization bugs surface here too.
package simnet

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"sync"
	"time"

	"github.com/devnabibia/Raft/internal/raft"
)

// Handler is implemented by *raft.Node.
type Handler interface {
	HandleRequestVote(ctx context.Context, req *raft.RequestVoteReq) (*raft.RequestVoteResp, error)
	HandleAppendEntries(ctx context.Context, req *raft.AppendEntriesReq) (*raft.AppendEntriesResp, error)
	HandleInstallSnapshot(ctx context.Context, req *raft.InstallSnapshotReq) (*raft.InstallSnapshotResp, error)
}

var (
	errRefused   = errors.New("simnet: connection refused (node is down)")
	errPartition = errors.New("simnet: network partition")
	errDropped   = errors.New("simnet: message dropped")
)

type link struct{ from, to uint64 }

type Network struct {
	mu       sync.Mutex
	handlers map[uint64]Handler
	blocked  map[link]bool
	drop     float64
	minD     time.Duration
	maxD     time.Duration
	rng      *rand.Rand
}

func New() *Network {
	return &Network{handlers: map[uint64]Handler{}, blocked: map[link]bool{},
		minD: 200 * time.Microsecond, maxD: 2 * time.Millisecond, rng: rand.New(rand.NewSource(time.Now().UnixNano()))}
}

func (n *Network) Register(id uint64, h Handler) {
	n.mu.Lock()
	n.handlers[id] = h
	n.mu.Unlock()
}

// Unregister makes a node unreachable (it crashed).
func (n *Network) Unregister(id uint64) {
	n.mu.Lock()
	delete(n.handlers, id)
	n.mu.Unlock()
}

// Cut blocks traffic in both directions between a and b.
func (n *Network) Cut(a, b uint64) {
	n.mu.Lock()
	n.blocked[link{a, b}], n.blocked[link{b, a}] = true, true
	n.mu.Unlock()
}

// CutOneWay blocks only from -> to (an asymmetric failure).
func (n *Network) CutOneWay(from, to uint64) {
	n.mu.Lock()
	n.blocked[link{from, to}] = true
	n.mu.Unlock()
}

// Isolate cuts id off from every other node in all.
func (n *Network) Isolate(id uint64, all []uint64) {
	for _, o := range all {
		if o != id {
			n.Cut(id, o)
		}
	}
}

// Partition splits the cluster: nodes in different groups cannot talk to each other.
func (n *Network) Partition(groups ...[]uint64) {
	for i, g := range groups {
		for _, h := range groups[i+1:] {
			for _, a := range g {
				for _, b := range h {
					n.Cut(a, b)
				}
			}
		}
	}
}

// Heal removes every partition and stops dropping messages.
func (n *Network) Heal() {
	n.mu.Lock()
	n.blocked = map[link]bool{}
	n.drop = 0
	n.mu.Unlock()
}

func (n *Network) SetDropRate(p float64) {
	n.mu.Lock()
	n.drop = p
	n.mu.Unlock()
}

func (n *Network) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	n.minD, n.maxD = min, max
	n.mu.Unlock()
}

func (n *Network) handler(id uint64) Handler {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.handlers[id]
}

// travel simulates one direction of a message crossing the network.
func (n *Network) travel(ctx context.Context, from, to uint64) error {
	n.mu.Lock()
	blocked := n.blocked[link{from, to}]
	dropped := n.drop > 0 && n.rng.Float64() < n.drop
	d := n.minD
	if n.maxD > n.minD {
		d += time.Duration(n.rng.Int63n(int64(n.maxD - n.minD)))
	}
	n.mu.Unlock()

	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	if blocked {
		return errPartition
	}
	if dropped {
		return errDropped
	}
	return nil
}

func clone[T any](v *T) *T {
	b, _ := json.Marshal(v)
	out := new(T)
	_ = json.Unmarshal(b, out)
	return out
}

// roundTrip delivers a request and its reply. Note that the reply can be lost even
// though the request was processed: the sender then sees an error but the effect happened.
func roundTrip[Req, Resp any](n *Network, ctx context.Context, from, to uint64, req *Req,
	call func(Handler, context.Context, *Req) (*Resp, error)) (*Resp, error) {
	if err := n.travel(ctx, from, to); err != nil {
		return nil, err
	}
	h := n.handler(to)
	if h == nil {
		return nil, errRefused
	}
	out, err := call(h, ctx, clone(req))
	if err != nil {
		return nil, err
	}
	if err := n.travel(ctx, to, from); err != nil {
		return nil, err
	}
	return clone(out), nil
}

// Transport returns the raft.Transport for the node `from`.
func (n *Network) Transport(from uint64) raft.Transport { return endpoint{n, from} }

type endpoint struct {
	n    *Network
	from uint64
}

func (e endpoint) RequestVote(ctx context.Context, to uint64, req *raft.RequestVoteReq) (*raft.RequestVoteResp, error) {
	return roundTrip(e.n, ctx, e.from, to, req, func(h Handler, c context.Context, r *raft.RequestVoteReq) (*raft.RequestVoteResp, error) {
		return h.HandleRequestVote(c, r)
	})
}

func (e endpoint) AppendEntries(ctx context.Context, to uint64, req *raft.AppendEntriesReq) (*raft.AppendEntriesResp, error) {
	return roundTrip(e.n, ctx, e.from, to, req, func(h Handler, c context.Context, r *raft.AppendEntriesReq) (*raft.AppendEntriesResp, error) {
		return h.HandleAppendEntries(c, r)
	})
}

func (e endpoint) InstallSnapshot(ctx context.Context, to uint64, req *raft.InstallSnapshotReq) (*raft.InstallSnapshotResp, error) {
	return roundTrip(e.n, ctx, e.from, to, req, func(h Handler, c context.Context, r *raft.InstallSnapshotReq) (*raft.InstallSnapshotResp, error) {
		return h.HandleInstallSnapshot(c, r)
	})
}
