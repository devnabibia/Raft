// Package kv is the replicated state machine: a string key-value store with
// compare-and-swap, atomic counters, and exactly-once client sessions.
package kv

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"

	"github.com/devnabibia/Raft/internal/raft"
)

type Op string

const (
	OpPut    Op = "put"
	OpDelete Op = "del"
	OpCAS    Op = "cas"
	OpIncr   Op = "incr"
)

// Command is what gets replicated through the Raft log.
type Command struct {
	Op    Op     `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
	// Expect is the CAS precondition: nil means "the key must not exist".
	Expect *string `json:"expect,omitempty"`
	Delta  int64   `json:"delta,omitempty"`
	// ClientID + Seq make retries safe: the store remembers the last request of each
	// client and replays its result instead of applying a duplicate (exactly-once).
	ClientID string `json:"cid,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
}

type Result struct {
	Found   bool   `json:"found,omitempty"` // del: the key existed
	Swapped bool   `json:"swapped,omitempty"`
	N       int64  `json:"n,omitempty"` // incr: the new value
	Err     string `json:"err,omitempty"`
}

type session struct {
	Seq       uint64 `json:"seq"`
	Result    Result `json:"result"`
	LastIndex uint64 `json:"last_index"`
}

const defaultMaxSessions = 10000

type Store struct {
	mu          sync.RWMutex
	data        map[string]string
	sessions    map[string]session
	maxSessions int
}

func NewStore() *Store {
	return &Store{data: map[string]string{}, sessions: map[string]session{}, maxSessions: defaultMaxSessions}
}

// Get reads local state. For a linearizable read, call it only after raft.ReadIndex + WaitApplied.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Dump returns a copy of all data (used by tests to compare replicas).
func (s *Store) Dump() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]string, len(s.data))
	for k, v := range s.data {
		out[k] = v
	}
	return out
}

// Apply implements raft.StateMachine. It must be deterministic: every replica
// applying the same log must reach the same state and return the same result.
func (s *Store) Apply(e raft.Entry) any {
	var c Command
	if err := json.Unmarshal(e.Data, &c); err != nil {
		return Result{Err: "malformed command"}
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if c.ClientID != "" {
		if sess, ok := s.sessions[c.ClientID]; ok {
			if c.Seq == sess.Seq {
				return sess.Result // a retry of the last request: do not apply twice
			}
			if c.Seq < sess.Seq {
				return Result{Err: "stale sequence number"}
			}
		}
	}
	res := s.exec(c)
	if c.ClientID != "" {
		s.sessions[c.ClientID] = session{Seq: c.Seq, Result: res, LastIndex: e.Index}
		s.evictLocked()
	}
	return res
}

func (s *Store) exec(c Command) Result {
	switch c.Op {
	case OpPut:
		s.data[c.Key] = c.Value
		return Result{}
	case OpDelete:
		_, ok := s.data[c.Key]
		delete(s.data, c.Key)
		return Result{Found: ok}
	case OpCAS:
		cur, exists := s.data[c.Key]
		if (c.Expect == nil && exists) || (c.Expect != nil && (!exists || cur != *c.Expect)) {
			return Result{}
		}
		s.data[c.Key] = c.Value
		return Result{Swapped: true}
	case OpIncr:
		var cur int64
		if v, ok := s.data[c.Key]; ok {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return Result{Err: fmt.Sprintf("value of %q is not an integer", c.Key)}
			}
			cur = n
		}
		if (c.Delta > 0 && cur > math.MaxInt64-c.Delta) || (c.Delta < 0 && cur < math.MinInt64-c.Delta) {
			return Result{Err: "integer overflow"}
		}
		cur += c.Delta
		s.data[c.Key] = strconv.FormatInt(cur, 10)
		return Result{N: cur}
	}
	return Result{Err: "unknown operation"}
}

// evictLocked bounds the session table. It must be deterministic (so all replicas
// evict the same sessions): drop the session whose last request is oldest in the log.
func (s *Store) evictLocked() {
	for len(s.sessions) > s.maxSessions {
		type kv struct {
			id  string
			idx uint64
		}
		all := make([]kv, 0, len(s.sessions))
		for id, sess := range s.sessions {
			all = append(all, kv{id, sess.LastIndex})
		}
		sort.Slice(all, func(i, j int) bool {
			if all[i].idx != all[j].idx {
				return all[i].idx < all[j].idx
			}
			return all[i].id < all[j].id
		})
		delete(s.sessions, all[0].id)
	}
}

type snapshotFile struct {
	Data     map[string]string  `json:"data"`
	Sessions map[string]session `json:"sessions"`
}

func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(snapshotFile{Data: s.data, Sessions: s.sessions})
}

func (s *Store) Restore(b []byte) error {
	var f snapshotFile
	if len(b) > 0 {
		if err := json.Unmarshal(b, &f); err != nil {
			return fmt.Errorf("kv: bad snapshot: %w", err)
		}
	}
	if f.Data == nil {
		f.Data = map[string]string{}
	}
	if f.Sessions == nil {
		f.Sessions = map[string]session{}
	}
	s.mu.Lock()
	s.data, s.sessions = f.Data, f.Sessions
	s.mu.Unlock()
	return nil
}
