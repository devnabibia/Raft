package raft

import (
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"
)

// memStorage is an in-memory Storage for protocol unit tests.
type memStorage struct {
	hs      HardState
	snap    *Snapshot
	entries []Entry
}

func (m *memStorage) Load() (Loaded, error) {
	return Loaded{HardState: m.hs, Snapshot: m.snap, Entries: append([]Entry(nil), m.entries...)}, nil
}
func (m *memStorage) SaveHardState(hs HardState) error { m.hs = hs; return nil }
func (m *memStorage) AppendEntries(from uint64, es []Entry) error {
	if from > 0 {
		cut := len(m.entries)
		for i, e := range m.entries {
			if e.Index >= from {
				cut = i
				break
			}
		}
		m.entries = m.entries[:cut]
	}
	m.entries = append(m.entries, es...)
	return nil
}
func (m *memStorage) SaveSnapshot(s Snapshot, rem []Entry) error {
	m.snap, m.entries = &s, append([]Entry(nil), rem...)
	return nil
}
func (m *memStorage) Close() error { return nil }

type nopSM struct{ restored []byte }

func (nopSM) Apply(Entry) any           { return nil }
func (nopSM) Snapshot() ([]byte, error) { return nil, nil }
func (s *nopSM) Restore(b []byte) error { s.restored = b; return nil }

// newTestNode builds a node (id 1 of {1,2,3}) that is NOT running: tests call its handlers directly.
func newTestNode(t *testing.T, term uint64, entryTerms ...uint64) (*Node, *memStorage) {
	t.Helper()
	ms := &memStorage{hs: HardState{Term: term}, entries: mkEntries(1, entryTerms...)}
	n, err := NewNode(Config{ID: 1, Peers: []uint64{1, 2, 3}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, ms, nil, &nopSM{})
	if err != nil {
		t.Fatal(err)
	}
	n.timer = time.NewTimer(time.Hour)
	return n, ms
}

func ae(term, prevIdx, prevTerm, commit uint64, entries ...Entry) *AppendEntriesReq {
	return &AppendEntriesReq{Term: term, Leader: 2, PrevLogIndex: prevIdx, PrevLogTerm: prevTerm, LeaderCommit: commit, Entries: entries}
}

func TestAppendEntriesRejectsStaleLeader(t *testing.T) {
	n, _ := newTestNode(t, 5, 1, 1)
	r := n.handleAppendEntries(ae(4, 2, 1, 0))
	if r.Success || r.Term != 5 {
		t.Fatalf("%+v", r)
	}
}

func TestAppendEntriesAppendsAndCapsCommitAtVerifiedEntries(t *testing.T) {
	n, ms := newTestNode(t, 1)
	r := n.handleAppendEntries(ae(1, 0, 0, 99, mkEntries(1, 1, 1, 1)...))
	if !r.Success || r.MatchIndex != 3 || n.commitIndex != 3 || len(ms.entries) != 3 {
		t.Fatalf("%+v commit=%d", r, n.commitIndex)
	}
	if n.leaderID != 2 || n.role != Follower {
		t.Fatal("did not recognise the leader")
	}
}

func TestAppendEntriesReplacesConflictingSuffix(t *testing.T) {
	n, ms := newTestNode(t, 1, 1, 1, 1) // index 3 is a stale entry from a deposed leader
	r := n.handleAppendEntries(ae(2, 2, 1, 0, mkEntries(3, 2, 2)...))
	if !r.Success || r.MatchIndex != 4 {
		t.Fatalf("%+v", r)
	}
	if !reflect.DeepEqual(termsOf(n.entries), []uint64{1, 1, 2, 2}) || !reflect.DeepEqual(termsOf(ms.entries), []uint64{1, 1, 2, 2}) {
		t.Fatalf("memory %v disk %v", termsOf(n.entries), termsOf(ms.entries))
	}
}

func TestDelayedDuplicateAppendMustNotTruncateNewerEntries(t *testing.T) {
	// Raft paper, figure 2: only delete entries that CONFLICT. A reordered/duplicated old
	// request that matches what we already have must leave the later entries alone.
	n, _ := newTestNode(t, 1, 1, 1, 1, 1)
	r := n.handleAppendEntries(ae(1, 1, 1, 0, mkEntries(2, 1, 1)...)) // carries only entries 2..3
	if !r.Success || r.MatchIndex != 3 {
		t.Fatalf("%+v", r)
	}
	if n.lastIndex() != 4 {
		t.Fatalf("a duplicate request truncated the log: last index %d, want 4", n.lastIndex())
	}
}

func TestAppendEntriesConflictHints(t *testing.T) {
	n, _ := newTestNode(t, 3, 1, 1, 2, 2, 2) // terms by index: 1,1,2,2,2

	r := n.handleAppendEntries(ae(3, 5, 3, 0)) // leader thinks index 5 has term 3
	if r.Success || r.ConflictTerm != 2 || r.ConflictIndex != 3 {
		t.Fatalf("expected to skip the whole term 2 run (from index 3), got %+v", r)
	}
	r = n.handleAppendEntries(ae(3, 9, 3, 0)) // far beyond our log
	if r.Success || r.ConflictTerm != 0 || r.ConflictIndex != 6 {
		t.Fatalf("expected 'my log ends at 5', got %+v", r)
	}
}

func TestFollowerCommitNeverExceedsVerifiedPrefix(t *testing.T) {
	n, _ := newTestNode(t, 1, 1, 1, 1, 1) // we hold 4 entries, but only the first 2 are verified by this heartbeat
	r := n.handleAppendEntries(ae(1, 2, 1, 4))
	if !r.Success || n.commitIndex != 2 {
		t.Fatalf("commit index %d: committing unverified entries is unsafe", n.commitIndex)
	}
}

func TestCommittedEntriesAreNeverTruncated(t *testing.T) {
	n, _ := newTestNode(t, 1, 1, 1, 1)
	n.commitIndex = 3
	defer func() {
		r := recover()
		if fe, ok := r.(fatalError); !ok || fe.err == nil {
			t.Fatalf("expected the invariant check to stop the node, got %v", r)
		}
	}()
	n.handleAppendEntries(ae(2, 1, 1, 0, mkEntries(2, 2)...)) // would overwrite committed index 2
}

func TestAppendEntriesOverlappingOwnSnapshot(t *testing.T) {
	ms := &memStorage{hs: HardState{Term: 1}, snap: &Snapshot{Index: 5, Term: 1, Data: []byte("s")}, entries: mkEntries(6, 1)}
	n, err := NewNode(Config{ID: 1, Peers: []uint64{1, 2, 3}}, ms, nil, &nopSM{})
	if err != nil {
		t.Fatal(err)
	}
	n.timer = time.NewTimer(time.Hour)
	if string(n.sm.(*nopSM).restored) != "s" || n.commitIndex != 5 || n.appliedIndex() != 5 {
		t.Fatal("state machine not restored from snapshot on load")
	}
	// The leader's request starts before our snapshot: entries 4,5 are inside it, 6,7 are what we need.
	r := n.handleAppendEntries(ae(1, 3, 1, 0, mkEntries(4, 1, 1, 1, 1)...))
	if !r.Success || r.MatchIndex != 7 || n.lastIndex() != 7 {
		t.Fatalf("%+v last=%d", r, n.lastIndex())
	}
}

func vote(term, cand, lastIdx, lastTerm uint64, pre bool) *RequestVoteReq {
	return &RequestVoteReq{Term: term, Candidate: cand, LastLogIndex: lastIdx, LastLogTerm: lastTerm, PreVote: pre}
}

func TestVoteOncePerTermAndItIsDurable(t *testing.T) {
	n, ms := newTestNode(t, 1, 1, 1)
	if r := n.handleVote(vote(2, 2, 2, 1, false)); !r.Granted || r.Term != 2 {
		t.Fatalf("%+v", r)
	}
	if ms.hs.Term != 2 || ms.hs.VotedFor != 2 {
		t.Fatalf("the vote was not persisted before replying: %+v", ms.hs)
	}
	if r := n.handleVote(vote(2, 3, 2, 1, false)); r.Granted {
		t.Fatal("voted twice in one term")
	}
	if r := n.handleVote(vote(2, 2, 2, 1, false)); !r.Granted {
		t.Fatal("a repeated request from the same candidate should get the same answer")
	}
	if r := n.handleVote(vote(1, 3, 2, 1, false)); r.Granted || r.Term != 2 {
		t.Fatalf("a stale term must be refused: %+v", r)
	}
}

func TestVoteRequiresUpToDateLog(t *testing.T) {
	n, _ := newTestNode(t, 1, 1, 2, 2) // our last entry: index 3, term 2
	cases := []struct {
		idx, term uint64
		want      bool
	}{{1, 1, false}, {9, 1, false}, {2, 2, false}, {3, 2, true}, {1, 3, true}}
	for _, c := range cases {
		n.votedFor = 0
		if r := n.handleVote(vote(5, 2, c.idx, c.term, false)); r.Granted != c.want {
			t.Errorf("candidate log (idx %d, term %d): granted=%v want %v", c.idx, c.term, r.Granted, c.want)
		}
	}
}

func TestPreVoteChangesNothing(t *testing.T) {
	n, ms := newTestNode(t, 4, 1, 1)
	r := n.handleVote(vote(5, 2, 2, 1, true))
	if !r.Granted || n.term != 4 || n.votedFor != 0 || ms.hs.Term != 4 {
		t.Fatalf("a pre-vote must not alter our term or vote: %+v term=%d", r, n.term)
	}
	if r := n.handleVote(vote(4, 2, 2, 1, true)); r.Granted { // not a higher term than ours
		t.Fatal("pre-vote granted for a non-future term")
	}
	if r := n.handleVote(vote(5, 2, 0, 0, true)); r.Granted { // candidate's log is behind
		t.Fatal("pre-vote granted to a candidate with a stale log")
	}
}

func TestLeaderStickinessRefusesVotesWhileLeaderIsAlive(t *testing.T) {
	n, _ := newTestNode(t, 3, 1, 1)
	n.handleAppendEntries(ae(3, 2, 1, 0)) // heartbeat from leader 2: we now have an active leader
	for _, pre := range []bool{true, false} {
		r := n.handleVote(vote(9, 3, 9, 9, pre))
		if r.Granted || r.Term != 3 || n.term != 3 || n.leaderID != 2 {
			t.Fatalf("pre=%v: a node with a live leader must ignore disruptive candidates: %+v term=%d", pre, r, n.term)
		}
	}
	n.lastHeard = time.Now().Add(-time.Hour) // the leader fell silent long ago
	if r := n.handleVote(vote(9, 3, 9, 9, false)); !r.Granted {
		t.Fatal("must vote once the leader is considered dead")
	}
}

func TestLeaderDoesNotCommitOldTermEntriesByCountingReplicas(t *testing.T) {
	// Figure 8 of the Raft paper: an entry from an earlier term that sits on a majority can
	// still be overwritten, so a new leader must not declare it committed by counting copies.
	n, _ := newTestNode(t, 4, 1, 2) // index 2 was written in term 2
	n.role, n.term = Leader, 4
	n.progress = map[uint64]*progress{2: {match: 2}, 3: {match: 2}} // replicated everywhere
	n.advanceCommit()
	if n.commitIndex != 0 {
		t.Fatalf("committed a previous-term entry by counting replicas (commit=%d): unsafe", n.commitIndex)
	}
	n.appendLocal([]Entry{{Index: 3, Term: 4, Type: EntryNoOp}}) // the leader's no-op for its own term
	n.progress[2].match = 3
	n.advanceCommit()
	if n.commitIndex != 3 {
		t.Fatalf("once an entry of the current term is on a majority, everything before it commits too: commit=%d", n.commitIndex)
	}
}

func TestInstallSnapshotKeepsMatchingSuffixAndDropsConflictingLog(t *testing.T) {
	n, ms := newTestNode(t, 2, 1, 1, 2, 2, 2) // indexes 1..5
	r := n.handleInstallSnapshot(&InstallSnapshotReq{Term: 2, Leader: 2, Index: 3, SnapTerm: 2, Data: []byte("S3")})
	if r.MatchIndex != 3 || n.snap.Index != 3 || n.lastIndex() != 5 || n.commitIndex != 3 || len(ms.entries) != 2 {
		t.Fatalf("matching entry at snapshot index: suffix must be kept: %+v snap=%d last=%d", r, n.snap.Index, n.lastIndex())
	}

	n2, _ := newTestNode(t, 2, 1, 1, 1, 1, 1)
	n2.handleInstallSnapshot(&InstallSnapshotReq{Term: 2, Leader: 2, Index: 3, SnapTerm: 2, Data: []byte("S")})
	if n2.lastIndex() != 3 || len(n2.entries) != 0 {
		t.Fatalf("a log that conflicts with the snapshot must be discarded: last=%d", n2.lastIndex())
	}
	// Already-covered snapshots are ignored.
	n2.commitIndex = 10
	if r := n2.handleInstallSnapshot(&InstallSnapshotReq{Term: 2, Leader: 2, Index: 5, SnapTerm: 2}); r.MatchIndex != 10 || n2.snap.Index != 3 {
		t.Fatalf("%+v", r)
	}
}

func TestConfigValidation(t *testing.T) {
	bad := []Config{
		{ID: 1, Peers: []uint64{2, 3}},
		{ID: 1, Peers: []uint64{1, 1}},
		{ID: 1, Peers: []uint64{0, 1}},
		{ID: 1, Peers: []uint64{1}, HeartbeatInterval: time.Second, ElectionTimeout: time.Second},
	}
	for i, c := range bad {
		if err := c.setDefaults(); err == nil {
			t.Errorf("config %d should be rejected", i)
		}
	}
}
