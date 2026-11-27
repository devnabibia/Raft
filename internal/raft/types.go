// Package raft is an implementation of the Raft consensus algorithm
// (Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm"),
// written from scratch with only the standard library.
//
// Implemented: leader election (with Pre-Vote and CheckQuorum), log replication
// with fast conflict backtracking, a crash-safe write-ahead log, snapshots with
// InstallSnapshot, and linearizable reads via ReadIndex. Membership is static.
package raft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"
)

type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

type EntryType uint8

const (
	EntryNormal EntryType = 1
	// EntryNoOp is appended by every new leader. Committing it commits all earlier
	// entries (a leader may only count replicas for entries of its own term).
	EntryNoOp EntryType = 2
)

type Entry struct {
	Index uint64    `json:"index"`
	Term  uint64    `json:"term"`
	Type  EntryType `json:"type"`
	Data  []byte    `json:"data,omitempty"`
}

// Snapshot is the state machine's state as of Index, replacing every log entry up to and including it.
type Snapshot struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data,omitempty"`
}

type HardState struct {
	Term     uint64
	VotedFor uint64
}

// ---------- RPC messages ----------

type RequestVoteReq struct {
	Term         uint64 `json:"term"`
	Candidate    uint64 `json:"candidate"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
	// PreVote asks "would you vote for me?" without anyone changing their term. A node
	// cut off from the cluster therefore cannot inflate its term and disrupt the
	// healthy majority when it reconnects.
	PreVote bool `json:"pre_vote"`
}

type RequestVoteResp struct {
	Term    uint64 `json:"term"`
	Granted bool   `json:"granted"`
}

type AppendEntriesReq struct {
	Term         uint64  `json:"term"`
	Leader       uint64  `json:"leader"`
	PrevLogIndex uint64  `json:"prev_log_index"`
	PrevLogTerm  uint64  `json:"prev_log_term"`
	Entries      []Entry `json:"entries,omitempty"`
	LeaderCommit uint64  `json:"leader_commit"`
	// Seq numbers leadership-confirmation rounds; it is echoed back and is what makes ReadIndex safe.
	Seq uint64 `json:"seq"`
}

type AppendEntriesResp struct {
	Term       uint64 `json:"term"`
	Success    bool   `json:"success"`
	MatchIndex uint64 `json:"match_index"`
	// On failure, hints that let the leader skip back over a whole conflicting term
	// at once instead of one entry per round trip.
	ConflictIndex uint64 `json:"conflict_index"`
	ConflictTerm  uint64 `json:"conflict_term"`
	Seq           uint64 `json:"seq"`
}

type InstallSnapshotReq struct {
	Term     uint64 `json:"term"`
	Leader   uint64 `json:"leader"`
	Index    uint64 `json:"index"`
	SnapTerm uint64 `json:"snap_term"`
	Data     []byte `json:"data"`
	Seq      uint64 `json:"seq"`
}

type InstallSnapshotResp struct {
	Term       uint64 `json:"term"`
	MatchIndex uint64 `json:"match_index"`
	Seq        uint64 `json:"seq"`
}

// Transport carries RPCs to other nodes. Errors mean "no usable answer" (timeout, refused...).
type Transport interface {
	RequestVote(ctx context.Context, to uint64, req *RequestVoteReq) (*RequestVoteResp, error)
	AppendEntries(ctx context.Context, to uint64, req *AppendEntriesReq) (*AppendEntriesResp, error)
	InstallSnapshot(ctx context.Context, to uint64, req *InstallSnapshotReq) (*InstallSnapshotResp, error)
}

// StateMachine is the replicated application. Apply is called once per committed
// entry, in log order, from a single goroutine.
type StateMachine interface {
	Apply(e Entry) any
	Snapshot() ([]byte, error)
	Restore(data []byte) error
}

// ---------- errors ----------

var (
	ErrStopped = errors.New("raft: node stopped")
	// ErrLeadershipLost means the proposal's log slot was taken by a different entry,
	// so the proposal was NOT committed at that index (it may still have been
	// replicated elsewhere: the outcome for the client is unknown).
	ErrLeadershipLost = errors.New("raft: leadership lost before the entry was committed")
)

// NotLeaderError is returned when a request needs the leader. Nothing was appended.
type NotLeaderError struct{ Leader uint64 }

func (e *NotLeaderError) Error() string {
	if e.Leader == 0 {
		return "raft: not the leader (no leader known right now)"
	}
	return fmt.Sprintf("raft: not the leader (leader is node %d)", e.Leader)
}

// ---------- config & status ----------

type Config struct {
	ID    uint64
	Peers []uint64 // every member of the cluster, including this node

	HeartbeatInterval time.Duration // default 50ms
	ElectionTimeout   time.Duration // default 300ms; actual timeout is random in [T, 2T)
	MaxEntriesPerMsg  int           // default 128
	// SnapshotThreshold: take a snapshot after this many entries have been applied
	// since the previous one. 0 disables snapshots.
	SnapshotThreshold int
	Logger            *slog.Logger
}

func (c *Config) setDefaults() error {
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = 300 * time.Millisecond
	}
	if c.MaxEntriesPerMsg == 0 {
		c.MaxEntriesPerMsg = 128
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if c.ElectionTimeout < 3*c.HeartbeatInterval {
		return fmt.Errorf("raft: ElectionTimeout (%v) must be at least 3x HeartbeatInterval (%v)", c.ElectionTimeout, c.HeartbeatInterval)
	}
	seen := map[uint64]bool{}
	found := false
	for _, p := range c.Peers {
		if p == 0 || seen[p] {
			return fmt.Errorf("raft: bad peer list %v (ids must be unique and non-zero)", c.Peers)
		}
		seen[p] = true
		found = found || p == c.ID
	}
	if !found {
		return fmt.Errorf("raft: node id %d is not in the peer list %v", c.ID, c.Peers)
	}
	return nil
}

type PeerStatus struct {
	ID        uint64 `json:"id"`
	Match     uint64 `json:"match"`
	Next      uint64 `json:"next"`
	LastAckMs int64  `json:"last_ack_ms"`
}

type Status struct {
	ID            uint64       `json:"id"`
	Role          string       `json:"role"`
	Term          uint64       `json:"term"`
	Leader        uint64       `json:"leader"`
	CommitIndex   uint64       `json:"commit_index"`
	Applied       uint64       `json:"applied"`
	LastIndex     uint64       `json:"last_index"`
	SnapshotIndex uint64       `json:"snapshot_index"`
	LogEntries    int          `json:"log_entries"`
	Peers         []PeerStatus `json:"peers,omitempty"`
}

// Future resolves when a proposed entry has been applied to the state machine.
type Future struct {
	Index, Term uint64
	ch          chan futureResult
}

type futureResult struct {
	val any
	err error
}

// Wait blocks until the entry is applied (returning the state machine's result),
// the entry is known not to have been committed, or ctx ends.
func (f *Future) Wait(ctx context.Context) (any, error) {
	select {
	case r := <-f.ch:
		return r.val, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
