package raft

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Node is one Raft participant.
//
// All consensus state is owned by a single goroutine (run), so there are no locks
// around it and every handler can be read top to bottom as a sequential program.
// Other goroutines talk to it over channels. Committed entries are handed to a
// separate applier goroutine, so a slow state machine never stalls consensus.
type Node struct {
	cfg     Config
	lg      *slog.Logger
	storage Storage
	tr      Transport
	sm      StateMachine
	others  []uint64

	// ---- owned by the run goroutine ----
	role        Role
	term        uint64
	votedFor    uint64
	leaderID    uint64
	entries     []Entry  // log entries after the snapshot: entries[i].Index == snap.Index+1+i
	snap        Snapshot // log prefix replaced by a snapshot (kept in memory to serve InstallSnapshot)
	commitIndex uint64
	queuedApply uint64 // highest index handed to the applier
	lastHeard   time.Time
	timer       *time.Timer
	rng         *rand.Rand
	round       uint64 // identifies the current election attempt, so late votes are ignored
	votes       map[uint64]bool
	progress    map[uint64]*progress
	seq         uint64 // leadership-confirmation round counter (see ReadIndex)
	termStart   uint64 // index of the no-op this leader appended on election
	reads       []*readReq

	rpcCh     chan *rpcReq
	respCh    chan *respEv
	proposeCh chan *proposeReq
	readCh    chan *readReq
	compactCh chan compactReq
	stopCh    chan struct{}
	stopOnce  sync.Once
	wg        sync.WaitGroup
	fatal     atomic.Value // error
	status    atomic.Pointer[Status]

	applyMu   sync.Mutex
	applyQ    []applyItem
	applyWake chan struct{}

	appliedMu      sync.Mutex
	applied        uint64
	appliedWaiters []*appliedWaiter

	futMu   sync.Mutex
	futures map[uint64]*Future
}

type progress struct {
	next, match uint64
	inflight    bool
	needSend    bool
	lastAck     time.Time
	ackSeq      uint64
}

type evKind uint8

const (
	evVote evKind = iota
	evAppend
	evSnapshot
)

type respEv struct {
	kind  evKind
	peer  uint64
	term  uint64 // our term when the request was sent
	round uint64
	err   error
	vreq  *RequestVoteReq
	vresp *RequestVoteResp
	areq  *AppendEntriesReq
	aresp *AppendEntriesResp
	sreq  *InstallSnapshotReq
	sresp *InstallSnapshotResp
}

type rpcReq struct {
	vote  *RequestVoteReq
	ae    *AppendEntriesReq
	snap  *InstallSnapshotReq
	reply chan any
}

type proposeReq struct {
	data  []byte
	reply chan proposeResp
}

type proposeResp struct {
	fut *Future
	err error
}

type readReq struct {
	ctx     context.Context
	reply   chan readResp
	index   uint64
	needSeq uint64
}

type readResp struct {
	index uint64
	err   error
}

type compactReq struct {
	index uint64
	data  []byte
}

type applyItem struct {
	entries []Entry
	snap    *Snapshot
}

type appliedWaiter struct {
	idx uint64
	ch  chan struct{}
}

type fatalError struct{ err error }

// NewNode loads persisted state (restoring the state machine from the snapshot) but does not start running.
func NewNode(cfg Config, st Storage, tr Transport, sm StateMachine) (*Node, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	loaded, err := st.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: loading persistent state: %w", err)
	}
	n := &Node{
		cfg: cfg, lg: cfg.Logger.With("node", cfg.ID), storage: st, tr: tr, sm: sm,
		rng:       rand.New(rand.NewSource(time.Now().UnixNano() + int64(cfg.ID)*7919)),
		rpcCh:     make(chan *rpcReq),
		respCh:    make(chan *respEv, 256),
		proposeCh: make(chan *proposeReq, 256),
		readCh:    make(chan *readReq, 256),
		compactCh: make(chan compactReq, 1),
		stopCh:    make(chan struct{}),
		applyWake: make(chan struct{}, 1),
		futures:   map[uint64]*Future{},
		term:      loaded.HardState.Term, votedFor: loaded.HardState.VotedFor,
	}
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			n.others = append(n.others, p)
		}
	}
	entries := loaded.Entries
	if loaded.Snapshot != nil {
		n.snap = *loaded.Snapshot
		entries = reconcile(n.snap, entries)
		if err := sm.Restore(n.snap.Data); err != nil {
			return nil, fmt.Errorf("raft: restoring state machine from snapshot: %w", err)
		}
		n.commitIndex, n.queuedApply, n.applied = n.snap.Index, n.snap.Index, n.snap.Index
	}
	n.entries = entries
	n.publishStatus()
	n.lg.Info("node loaded", "term", n.term, "snapshot_index", n.snap.Index, "log_entries", len(n.entries))
	return n, nil
}

func (n *Node) Start() {
	n.timer = time.NewTimer(n.randTimeout())
	n.wg.Add(2)
	go n.run()
	go n.applyLoop()
}

// Stop halts the node (a simulated crash from the outside: no goodbye messages are sent).
func (n *Node) Stop() error {
	n.stopOnce.Do(func() { close(n.stopCh) })
	n.wg.Wait()
	n.failAllFutures(ErrStopped)
	return n.storage.Close()
}

func (n *Node) ID() uint64 { return n.cfg.ID }

// Err reports the error that stopped the node, if it stopped because of a storage failure.
func (n *Node) Err() error {
	if v := n.fatal.Load(); v != nil {
		return v.(error)
	}
	return nil
}

func (n *Node) Status() Status {
	st := *n.status.Load()
	st.Applied = n.appliedIndex()
	return st
}

func (n *Node) publishStatus() {
	st := &Status{ID: n.cfg.ID, Role: n.role.String(), Term: n.term, Leader: n.leaderID,
		CommitIndex: n.commitIndex, LastIndex: n.lastIndex(), SnapshotIndex: n.snap.Index, LogEntries: len(n.entries)}
	if n.role == Leader {
		now := time.Now()
		for _, p := range n.others {
			if pr := n.progress[p]; pr != nil {
				st.Peers = append(st.Peers, PeerStatus{ID: p, Match: pr.match, Next: pr.next, LastAckMs: now.Sub(pr.lastAck).Milliseconds()})
			}
		}
	}
	n.status.Store(st)
}

// ---------- helpers over the log ----------

func (n *Node) quorum() int { return len(n.cfg.Peers)/2 + 1 }

func (n *Node) lastIndex() uint64 { return n.snap.Index + uint64(len(n.entries)) }

func (n *Node) lastTerm() uint64 {
	if len(n.entries) > 0 {
		return n.entries[len(n.entries)-1].Term
	}
	return n.snap.Term
}

func (n *Node) termAt(i uint64) (uint64, bool) {
	switch {
	case i == n.snap.Index:
		return n.snap.Term, true
	case i < n.snap.Index || i > n.lastIndex():
		return 0, false
	}
	return n.entries[i-n.snap.Index-1].Term, true
}

// slice returns entries lo..hi inclusive (lo must be after the snapshot).
func (n *Node) slice(lo, hi uint64) []Entry {
	if hi < lo {
		return nil
	}
	return n.entries[lo-n.snap.Index-1 : hi-n.snap.Index]
}

func (n *Node) lastIndexOfTerm(term uint64) (uint64, bool) {
	for i := len(n.entries) - 1; i >= 0; i-- {
		if n.entries[i].Term == term {
			return n.entries[i].Index, true
		}
		if n.entries[i].Term < term {
			break
		}
	}
	return 0, false
}

func (n *Node) upToDate(lastIdx, lastTerm uint64) bool {
	myT := n.lastTerm()
	return lastTerm > myT || (lastTerm == myT && lastIdx >= n.lastIndex())
}

// must makes a storage failure fatal: a node that cannot persist must stop rather
// than answer as if it had (that would break Raft's safety guarantees).
func (n *Node) must(err error) {
	if err != nil {
		panic(fatalError{err})
	}
}

func (n *Node) invariant(ok bool, format string, a ...any) {
	if !ok {
		panic(fatalError{fmt.Errorf("raft invariant violated: "+format, a...)})
	}
}

func (n *Node) persistHardState() {
	n.must(n.storage.SaveHardState(HardState{Term: n.term, VotedFor: n.votedFor}))
}

func (n *Node) appendLocal(es []Entry) {
	n.must(n.storage.AppendEntries(0, es))
	n.entries = append(n.entries, es...)
}

// ---------- the event loop ----------

func (n *Node) run() {
	defer n.wg.Done()
	defer func() {
		if r := recover(); r != nil {
			fe, ok := r.(fatalError)
			if !ok {
				panic(r)
			}
			n.lg.Error("FATAL: stopping node", "err", fe.err)
			n.fatal.Store(fe.err)
			n.stopOnce.Do(func() { close(n.stopCh) })
		}
	}()
	hb := time.NewTicker(n.cfg.HeartbeatInterval)
	defer hb.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case r := <-n.rpcCh:
			n.handleRPC(r)
		case ev := <-n.respCh:
			n.handleResp(ev)
		case p := <-n.proposeCh:
			n.handlePropose(p)
		case r := <-n.readCh:
			n.handleRead(r)
		case c := <-n.compactCh:
			n.handleCompact(c)
		case <-n.timer.C:
			n.onElectionTimeout()
		case <-hb.C:
			n.onHeartbeat()
		}
		n.publishStatus()
	}
}

func (n *Node) randTimeout() time.Duration {
	return n.cfg.ElectionTimeout + time.Duration(n.rng.Int63n(int64(n.cfg.ElectionTimeout)))
}

func (n *Node) resetTimer() {
	if !n.timer.Stop() {
		select {
		case <-n.timer.C:
		default:
		}
	}
	n.timer.Reset(n.randTimeout())
}

func (n *Node) post(ev *respEv) {
	select {
	case n.respCh <- ev:
	case <-n.stopCh:
	}
}

// ---------- role changes ----------

func (n *Node) becomeFollower(term, leader uint64) {
	if term > n.term {
		n.term, n.votedFor = term, 0
		n.persistHardState()
	}
	if n.role == Leader {
		n.lg.Info("stepping down", "term", n.term)
	}
	n.role, n.leaderID, n.progress = Follower, leader, nil
	n.failReads(&NotLeaderError{Leader: leader})
	n.resetTimer()
}

func (n *Node) onElectionTimeout() {
	if n.role == Leader {
		n.resetTimer()
		return
	}
	n.startPreVote()
}

// startPreVote: before disturbing anyone with a higher term, ask whether a majority
// WOULD vote for us. Only then do we start a real election.
func (n *Node) startPreVote() {
	n.role, n.leaderID = PreCandidate, 0
	n.round++
	n.votes = map[uint64]bool{n.cfg.ID: true}
	n.resetTimer()
	if len(n.votes) >= n.quorum() {
		n.startElection()
		return
	}
	n.broadcastVote(&RequestVoteReq{Term: n.term + 1, Candidate: n.cfg.ID,
		LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm(), PreVote: true})
}

func (n *Node) startElection() {
	n.term++
	n.votedFor = n.cfg.ID
	n.persistHardState() // the vote must be durable before anyone can see it
	n.role = Candidate
	n.round++
	n.votes = map[uint64]bool{n.cfg.ID: true}
	n.lg.Info("starting election", "term", n.term)
	n.resetTimer()
	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
		return
	}
	n.broadcastVote(&RequestVoteReq{Term: n.term, Candidate: n.cfg.ID, LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm()})
}

func (n *Node) broadcastVote(req *RequestVoteReq) {
	round, term := n.round, n.term
	for _, p := range n.others {
		go func(p uint64) {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
			defer cancel()
			resp, err := n.tr.RequestVote(ctx, p, req)
			n.post(&respEv{kind: evVote, peer: p, term: term, round: round, err: err, vreq: req, vresp: resp})
		}(p)
	}
}

func (n *Node) becomeLeader() {
	n.role, n.leaderID = Leader, n.cfg.ID
	n.lg.Info("became leader", "term", n.term, "last_index", n.lastIndex())
	now := time.Now()
	n.progress = map[uint64]*progress{}
	for _, p := range n.others {
		n.progress[p] = &progress{next: n.lastIndex() + 1, lastAck: now}
	}
	noop := Entry{Index: n.lastIndex() + 1, Term: n.term, Type: EntryNoOp}
	n.appendLocal([]Entry{noop})
	n.termStart = noop.Index
	n.seq++
	n.broadcastAppend()
	n.advanceCommit()
}

// hasActiveLeader implements leader stickiness: a node that has recently heard
// from a working leader refuses to help elect someone else.
func (n *Node) hasActiveLeader() bool {
	if n.role == Leader {
		return n.quorumActive()
	}
	return n.leaderID != 0 && time.Since(n.lastHeard) < n.cfg.ElectionTimeout
}

func (n *Node) quorumActive() bool {
	count := 1
	now := time.Now()
	for _, p := range n.others {
		if pr := n.progress[p]; pr != nil && now.Sub(pr.lastAck) < n.cfg.ElectionTimeout {
			count++
		}
	}
	return count >= n.quorum()
}

// ---------- RPC entry points ----------

func (n *Node) call(ctx context.Context, r *rpcReq) (any, error) {
	r.reply = make(chan any, 1)
	select {
	case n.rpcCh <- r:
	case <-n.stopCh:
		return nil, ErrStopped
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case v := <-r.reply:
		return v, nil
	case <-n.stopCh:
		return nil, ErrStopped
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *Node) HandleRequestVote(ctx context.Context, req *RequestVoteReq) (*RequestVoteResp, error) {
	v, err := n.call(ctx, &rpcReq{vote: req})
	if err != nil {
		return nil, err
	}
	return v.(*RequestVoteResp), nil
}

func (n *Node) HandleAppendEntries(ctx context.Context, req *AppendEntriesReq) (*AppendEntriesResp, error) {
	v, err := n.call(ctx, &rpcReq{ae: req})
	if err != nil {
		return nil, err
	}
	return v.(*AppendEntriesResp), nil
}

func (n *Node) HandleInstallSnapshot(ctx context.Context, req *InstallSnapshotReq) (*InstallSnapshotResp, error) {
	v, err := n.call(ctx, &rpcReq{snap: req})
	if err != nil {
		return nil, err
	}
	return v.(*InstallSnapshotResp), nil
}

func (n *Node) handleRPC(r *rpcReq) {
	switch {
	case r.vote != nil:
		r.reply <- n.handleVote(r.vote)
	case r.ae != nil:
		r.reply <- n.handleAppendEntries(r.ae)
	case r.snap != nil:
		r.reply <- n.handleInstallSnapshot(r.snap)
	}
}

func (n *Node) handleVote(req *RequestVoteReq) *RequestVoteResp {
	if n.hasActiveLeader() && req.Candidate != n.leaderID {
		return &RequestVoteResp{Term: n.term} // sticky: leave our term and state untouched
	}
	upToDate := n.upToDate(req.LastLogIndex, req.LastLogTerm)
	if req.PreVote {
		return &RequestVoteResp{Term: n.term, Granted: req.Term > n.term && upToDate}
	}
	if req.Term < n.term {
		return &RequestVoteResp{Term: n.term}
	}
	if req.Term > n.term {
		n.becomeFollower(req.Term, 0)
	}
	grant := (n.votedFor == 0 || n.votedFor == req.Candidate) && upToDate
	if grant {
		n.votedFor = req.Candidate
		n.persistHardState() // durable before the vote leaves this node
		n.resetTimer()
	}
	return &RequestVoteResp{Term: n.term, Granted: grant}
}

// ---------- follower: AppendEntries ----------

func (n *Node) handleAppendEntries(req *AppendEntriesReq) *AppendEntriesResp {
	resp := &AppendEntriesResp{Term: n.term, Seq: req.Seq}
	if req.Term < n.term {
		return resp // a deposed leader: tell it the new term
	}
	if req.Term > n.term || n.role != Follower {
		n.becomeFollower(req.Term, req.Leader)
	}
	n.leaderID = req.Leader
	n.lastHeard = time.Now()
	n.resetTimer()
	resp.Term = n.term

	prev, entries := req.PrevLogIndex, req.Entries
	if prev < n.snap.Index {
		// Part of what the leader sent is already inside our snapshot (committed, so identical).
		skip := n.snap.Index - prev
		if uint64(len(entries)) <= skip {
			resp.Success, resp.MatchIndex = true, prev+uint64(len(entries))
			n.followerCommit(req.LeaderCommit, resp.MatchIndex)
			return resp
		}
		entries, prev = entries[skip:], n.snap.Index
	} else {
		if prev > n.lastIndex() {
			resp.ConflictIndex = n.lastIndex() + 1 // our log is too short
			return resp
		}
		if t, _ := n.termAt(prev); t != req.PrevLogTerm {
			resp.ConflictTerm = t
			ci := prev
			for ci-1 > n.snap.Index {
				if pt, _ := n.termAt(ci - 1); pt != t {
					break
				}
				ci--
			}
			resp.ConflictIndex = ci // first index of the conflicting term: skip it in one step
			return resp
		}
	}

	for i, e := range entries {
		if e.Index != prev+uint64(i)+1 {
			return resp // malformed request: refuse
		}
	}

	// Skip entries we already have; the first mismatch means our suffix is stale: delete it.
	var truncateFrom uint64
	var toAppend []Entry
	for i, e := range entries {
		if e.Index <= n.lastIndex() {
			if t, _ := n.termAt(e.Index); t == e.Term {
				continue
			}
			truncateFrom, toAppend = e.Index, entries[i:]
		} else {
			toAppend = entries[i:]
		}
		break
	}
	if truncateFrom > 0 {
		n.invariant(truncateFrom > n.commitIndex, "asked to truncate committed entry %d (commit index %d)", truncateFrom, n.commitIndex)
	}
	if truncateFrom > 0 || len(toAppend) > 0 {
		n.must(n.storage.AppendEntries(truncateFrom, toAppend)) // durable BEFORE we acknowledge
		if truncateFrom > 0 {
			n.entries = n.entries[:truncateFrom-n.snap.Index-1]
			n.failFutures(truncateFrom, ErrLeadershipLost)
		}
		n.entries = append(n.entries, toAppend...)
	}

	match := prev + uint64(len(entries))
	n.followerCommit(req.LeaderCommit, match)
	resp.Success, resp.MatchIndex = true, match
	return resp
}

// followerCommit moves the commit index up to what the leader says, but never beyond
// the entries this request actually verified (our log may hold unverified extras).
func (n *Node) followerCommit(leaderCommit, verified uint64) {
	c := leaderCommit
	if verified < c {
		c = verified
	}
	if c > n.commitIndex {
		n.commitIndex = c
		n.queueApply()
	}
}

func (n *Node) handleInstallSnapshot(req *InstallSnapshotReq) *InstallSnapshotResp {
	resp := &InstallSnapshotResp{Term: n.term, Seq: req.Seq}
	if req.Term < n.term {
		return resp
	}
	if req.Term > n.term || n.role != Follower {
		n.becomeFollower(req.Term, req.Leader)
	}
	n.leaderID = req.Leader
	n.lastHeard = time.Now()
	n.resetTimer()
	resp.Term = n.term

	if req.Index <= n.commitIndex { // we already have everything this snapshot covers
		resp.MatchIndex = n.commitIndex
		return resp
	}
	snap := Snapshot{Index: req.Index, Term: req.SnapTerm, Data: req.Data}
	var remaining []Entry
	if t, ok := n.termAt(req.Index); ok && t == req.SnapTerm {
		remaining = append([]Entry(nil), n.slice(req.Index+1, n.lastIndex())...) // keep the matching suffix
	}
	n.must(n.storage.SaveSnapshot(snap, remaining))
	n.snap, n.entries = snap, remaining
	n.commitIndex, n.queuedApply = req.Index, req.Index
	n.failFuturesUpTo(req.Index, ErrLeadershipLost)
	n.pushApply(applyItem{snap: &snap})
	n.lg.Info("installed snapshot from leader", "index", snap.Index, "term", snap.Term, "bytes", len(snap.Data))
	resp.MatchIndex = req.Index
	return resp
}

// ---------- leader: replication ----------

func (n *Node) onHeartbeat() {
	if n.role != Leader {
		return
	}
	if !n.quorumActive() { // CheckQuorum: a leader cut off from the majority must not pretend otherwise
		n.lg.Warn("lost contact with a majority, stepping down", "term", n.term)
		n.becomeFollower(n.term, 0)
		return
	}
	n.seq++
	n.broadcastAppend()
	n.releaseReads()
}

func (n *Node) broadcastAppend() {
	for _, p := range n.others {
		n.sendAppend(p)
	}
}

func (n *Node) sendAppend(p uint64) {
	pr := n.progress[p]
	if pr == nil {
		return
	}
	if pr.inflight { // one RPC in flight per peer; remember to send again when it returns
		pr.needSend = true
		return
	}
	pr.needSend = false
	if pr.next <= n.snap.Index {
		n.sendSnapshot(p, pr)
		return
	}
	prev := pr.next - 1
	prevTerm, _ := n.termAt(prev)
	var ents []Entry
	if last := n.lastIndex(); last >= pr.next {
		hi := last
		if max := pr.next + uint64(n.cfg.MaxEntriesPerMsg) - 1; hi > max {
			hi = max
		}
		ents = append([]Entry(nil), n.slice(pr.next, hi)...)
	}
	req := &AppendEntriesReq{Term: n.term, Leader: n.cfg.ID, PrevLogIndex: prev, PrevLogTerm: prevTerm,
		Entries: ents, LeaderCommit: n.commitIndex, Seq: n.seq}
	pr.inflight = true
	term := n.term
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.ElectionTimeout)
		defer cancel()
		resp, err := n.tr.AppendEntries(ctx, p, req)
		n.post(&respEv{kind: evAppend, peer: p, term: term, err: err, areq: req, aresp: resp})
	}()
}

func (n *Node) sendSnapshot(p uint64, pr *progress) {
	req := &InstallSnapshotReq{Term: n.term, Leader: n.cfg.ID, Index: n.snap.Index, SnapTerm: n.snap.Term, Data: n.snap.Data, Seq: n.seq}
	pr.inflight = true
	term := n.term
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*n.cfg.ElectionTimeout)
		defer cancel()
		resp, err := n.tr.InstallSnapshot(ctx, p, req)
		n.post(&respEv{kind: evSnapshot, peer: p, term: term, err: err, sreq: req, sresp: resp})
	}()
}

func (n *Node) handleResp(ev *respEv) {
	switch ev.kind {
	case evVote:
		n.handleVoteResp(ev)
	case evAppend:
		n.handleAppendResp(ev)
	case evSnapshot:
		n.handleSnapshotResp(ev)
	}
}

func (n *Node) handleVoteResp(ev *respEv) {
	if ev.err != nil || ev.vresp == nil {
		return
	}
	resp := ev.vresp
	if resp.Term > n.term { // someone is ahead of us: we are not a viable candidate
		n.becomeFollower(resp.Term, 0)
		return
	}
	if ev.vreq.PreVote {
		if n.role != PreCandidate || ev.round != n.round || !resp.Granted {
			return
		}
		n.votes[ev.peer] = true
		if len(n.votes) >= n.quorum() {
			n.startElection()
		}
		return
	}
	if n.role != Candidate || ev.term != n.term || !resp.Granted {
		return
	}
	n.votes[ev.peer] = true
	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
	}
}

func (n *Node) handleAppendResp(ev *respEv) {
	if n.role != Leader || ev.term != n.term {
		return // from an earlier leadership: ignore
	}
	pr := n.progress[ev.peer]
	if pr == nil {
		return
	}
	pr.inflight = false
	if ev.err != nil {
		return // the next heartbeat retries
	}
	resp := ev.aresp
	if resp.Term > n.term {
		n.becomeFollower(resp.Term, 0)
		return
	}
	pr.lastAck = time.Now()
	if resp.Seq > pr.ackSeq {
		pr.ackSeq = resp.Seq
	}

	if resp.Success {
		if resp.MatchIndex > pr.match {
			pr.match = resp.MatchIndex
		}
		pr.next = pr.match + 1
		n.advanceCommit()
	} else {
		old := pr.next
		next := resp.ConflictIndex
		if resp.ConflictTerm != 0 {
			if idx, ok := n.lastIndexOfTerm(resp.ConflictTerm); ok {
				next = idx + 1 // we have that term too: resume right after our last entry of it
			}
		}
		if next < pr.match+1 {
			next = pr.match + 1
		}
		if next >= old {
			next = old - 1
		}
		if next < pr.match+1 {
			next = pr.match + 1
		}
		pr.next = next
		if pr.next < old {
			n.sendAppend(ev.peer)
		}
		n.releaseReads()
		return
	}
	n.releaseReads()
	if pr.needSend || pr.next <= n.lastIndex() {
		n.sendAppend(ev.peer)
	}
}

func (n *Node) handleSnapshotResp(ev *respEv) {
	if n.role != Leader || ev.term != n.term {
		return
	}
	pr := n.progress[ev.peer]
	if pr == nil {
		return
	}
	pr.inflight = false
	if ev.err != nil {
		return
	}
	resp := ev.sresp
	if resp.Term > n.term {
		n.becomeFollower(resp.Term, 0)
		return
	}
	pr.lastAck = time.Now()
	if resp.Seq > pr.ackSeq {
		pr.ackSeq = resp.Seq
	}
	if resp.MatchIndex > pr.match {
		pr.match = resp.MatchIndex
	}
	pr.next = pr.match + 1
	n.advanceCommit()
	n.releaseReads()
	if pr.needSend || pr.next <= n.lastIndex() {
		n.sendAppend(ev.peer)
	}
}

// advanceCommit commits the highest index replicated on a majority. Only entries of the
// leader's CURRENT term are committed by counting replicas (Raft paper, section 5.4.2);
// earlier ones become committed indirectly along with them.
func (n *Node) advanceCommit() {
	matches := make([]uint64, 0, len(n.cfg.Peers))
	matches = append(matches, n.lastIndex())
	for _, p := range n.others {
		matches = append(matches, n.progress[p].match)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	idx := matches[n.quorum()-1]
	if idx > n.commitIndex {
		if t, ok := n.termAt(idx); ok && t == n.term {
			n.commitIndex = idx
			n.queueApply()
		}
	}
}

// ---------- proposals and reads ----------

// Propose appends data to the log if this node is the leader. The returned Future
// resolves once the entry has been committed and applied.
func (n *Node) Propose(ctx context.Context, data []byte) (*Future, error) {
	req := &proposeReq{data: data, reply: make(chan proposeResp, 1)}
	select {
	case n.proposeCh <- req:
	case <-n.stopCh:
		return nil, ErrStopped
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case r := <-req.reply:
		return r.fut, r.err
	case <-n.stopCh:
		return nil, ErrStopped
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *Node) handlePropose(first *proposeReq) {
	batch := []*proposeReq{first}
drain:
	for len(batch) < 128 { // group commit: many proposals share one fsync
		select {
		case p := <-n.proposeCh:
			batch = append(batch, p)
		default:
			break drain
		}
	}
	if n.role != Leader {
		for _, p := range batch {
			p.reply <- proposeResp{err: &NotLeaderError{Leader: n.leaderID}}
		}
		return
	}
	ents := make([]Entry, len(batch))
	base := n.lastIndex()
	for i, p := range batch {
		ents[i] = Entry{Index: base + 1 + uint64(i), Term: n.term, Type: EntryNormal, Data: p.data}
	}
	n.appendLocal(ents)
	for i, p := range batch {
		p.reply <- proposeResp{fut: n.newFuture(ents[i].Index, ents[i].Term)}
	}
	n.broadcastAppend()
	n.advanceCommit() // single-node clusters commit immediately
}

// ReadIndex returns a log index such that, once the state machine has applied it,
// a local read is linearizable. The leader first confirms (with a round of
// heartbeats that must reach a majority) that it was still the leader after the
// read arrived, so a deposed leader can never serve a stale read.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	req := &readReq{ctx: ctx, reply: make(chan readResp, 1)}
	select {
	case n.readCh <- req:
	case <-n.stopCh:
		return 0, ErrStopped
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	select {
	case r := <-req.reply:
		return r.index, r.err
	case <-n.stopCh:
		return 0, ErrStopped
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (n *Node) handleRead(r *readReq) {
	if n.role != Leader {
		r.reply <- readResp{err: &NotLeaderError{Leader: n.leaderID}}
		return
	}
	// termStart guards the first moments of a term: until our no-op commits we cannot be
	// sure our commit index reflects everything committed by earlier leaders.
	r.index = n.commitIndex
	if n.termStart > r.index {
		r.index = n.termStart
	}
	n.seq++
	r.needSeq = n.seq
	n.reads = append(n.reads, r)
	n.broadcastAppend()
	n.releaseReads()
}

func (n *Node) releaseReads() {
	if len(n.reads) == 0 || n.role != Leader {
		return
	}
	seqs := make([]uint64, 0, len(n.cfg.Peers))
	seqs = append(seqs, n.seq) // this node trivially confirms itself
	for _, p := range n.others {
		seqs = append(seqs, n.progress[p].ackSeq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] > seqs[j] })
	confirmed := seqs[n.quorum()-1] // the highest round a majority has acknowledged
	keep := n.reads[:0]
	for _, r := range n.reads {
		switch {
		case r.ctx.Err() != nil:
		case r.needSeq <= confirmed:
			r.reply <- readResp{index: r.index}
		default:
			keep = append(keep, r)
		}
	}
	n.reads = keep
}

func (n *Node) failReads(err error) {
	for _, r := range n.reads {
		r.reply <- readResp{err: err}
	}
	n.reads = nil
}

// ---------- snapshots ----------

func (n *Node) handleCompact(c compactReq) {
	if c.index <= n.snap.Index || c.index > n.commitIndex {
		return
	}
	term, ok := n.termAt(c.index)
	if !ok {
		return
	}
	remaining := append([]Entry(nil), n.slice(c.index+1, n.lastIndex())...)
	s := Snapshot{Index: c.index, Term: term, Data: c.data}
	n.must(n.storage.SaveSnapshot(s, remaining))
	n.snap, n.entries = s, remaining
	n.lg.Info("log compacted", "snapshot_index", s.Index, "log_entries", len(n.entries), "snapshot_bytes", len(s.Data))
}

// ---------- applying committed entries ----------

func (n *Node) queueApply() {
	if n.commitIndex <= n.queuedApply {
		return
	}
	ents := append([]Entry(nil), n.slice(n.queuedApply+1, n.commitIndex)...)
	n.queuedApply = n.commitIndex
	n.pushApply(applyItem{entries: ents})
}

func (n *Node) pushApply(it applyItem) {
	n.applyMu.Lock()
	n.applyQ = append(n.applyQ, it)
	n.applyMu.Unlock()
	select {
	case n.applyWake <- struct{}{}:
	default:
	}
}

func (n *Node) nextApply() ([]applyItem, bool) {
	for {
		n.applyMu.Lock()
		if len(n.applyQ) > 0 {
			items := n.applyQ
			n.applyQ = nil
			n.applyMu.Unlock()
			return items, true
		}
		n.applyMu.Unlock()
		select {
		case <-n.applyWake:
		case <-n.stopCh:
			return nil, false
		}
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()
	sinceSnap := 0
	for {
		items, ok := n.nextApply()
		if !ok {
			return
		}
		for _, it := range items {
			if it.snap != nil {
				if err := n.sm.Restore(it.snap.Data); err != nil {
					n.lg.Error("FATAL: cannot restore state machine from snapshot", "err", err)
					n.fatal.Store(err)
					n.stopOnce.Do(func() { close(n.stopCh) })
					return
				}
				n.failFuturesUpTo(it.snap.Index, ErrLeadershipLost)
				n.setApplied(it.snap.Index)
				sinceSnap = 0
				continue
			}
			for _, e := range it.entries {
				var res any
				if e.Type == EntryNormal {
					res = n.sm.Apply(e)
				}
				n.resolve(e.Index, e.Term, res)
				n.setApplied(e.Index)
				sinceSnap++
			}
		}
		if n.cfg.SnapshotThreshold > 0 && sinceSnap >= n.cfg.SnapshotThreshold {
			data, err := n.sm.Snapshot()
			if err != nil {
				n.lg.Error("snapshot failed", "err", err)
				continue
			}
			select {
			case n.compactCh <- compactReq{index: n.appliedIndex(), data: data}:
				sinceSnap = 0
			case <-n.stopCh:
				return
			}
		}
	}
}

func (n *Node) appliedIndex() uint64 {
	n.appliedMu.Lock()
	defer n.appliedMu.Unlock()
	return n.applied
}

func (n *Node) setApplied(idx uint64) {
	n.appliedMu.Lock()
	n.applied = idx
	keep := n.appliedWaiters[:0]
	for _, w := range n.appliedWaiters {
		if w.idx <= idx {
			close(w.ch)
		} else {
			keep = append(keep, w)
		}
	}
	n.appliedWaiters = keep
	n.appliedMu.Unlock()
}

// WaitApplied blocks until the state machine has applied every entry up to idx.
func (n *Node) WaitApplied(ctx context.Context, idx uint64) error {
	n.appliedMu.Lock()
	if n.applied >= idx {
		n.appliedMu.Unlock()
		return nil
	}
	w := &appliedWaiter{idx: idx, ch: make(chan struct{})}
	n.appliedWaiters = append(n.appliedWaiters, w)
	n.appliedMu.Unlock()
	select {
	case <-w.ch:
		return nil
	case <-n.stopCh:
		return ErrStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ---------- futures ----------

func (n *Node) newFuture(idx, term uint64) *Future {
	f := &Future{Index: idx, Term: term, ch: make(chan futureResult, 1)}
	n.futMu.Lock()
	n.futures[idx] = f
	n.futMu.Unlock()
	return f
}

// resolve completes the future for idx. If the entry applied at idx has a different
// term than the one we proposed, our proposal was overwritten by another leader's.
func (n *Node) resolve(idx, term uint64, val any) {
	n.futMu.Lock()
	f := n.futures[idx]
	delete(n.futures, idx)
	n.futMu.Unlock()
	if f == nil {
		return
	}
	if f.Term == term {
		f.ch <- futureResult{val: val}
	} else {
		f.ch <- futureResult{err: ErrLeadershipLost}
	}
}

func (n *Node) failFutures(from uint64, err error) {
	n.futMu.Lock()
	defer n.futMu.Unlock()
	for idx, f := range n.futures {
		if idx >= from {
			f.ch <- futureResult{err: err}
			delete(n.futures, idx)
		}
	}
}

func (n *Node) failFuturesUpTo(to uint64, err error) {
	n.futMu.Lock()
	defer n.futMu.Unlock()
	for idx, f := range n.futures {
		if idx <= to {
			f.ch <- futureResult{err: err}
			delete(n.futures, idx)
		}
	}
}

func (n *Node) failAllFutures(err error) { n.failFutures(0, err) }
