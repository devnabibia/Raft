package testcluster

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/devnabibia/Raft/internal/raft"
	"github.com/devnabibia/Raft/internal/server"
)

const (
	hb = 15 * time.Millisecond
	et = 150 * time.Millisecond
)

func newCluster(t *testing.T, n, snapThreshold int) *Cluster {
	t.Helper()
	c := New(t.TempDir(), n, Config{Heartbeat: hb, Election: et, SnapshotThreshold: snapThreshold})
	if err := c.StartAll(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func ctxT(d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	_ = cancel // released when the timeout fires; tests are short-lived
	return ctx
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func put(t *testing.T, c *Cluster, key, val string) {
	t.Helper()
	if err := c.Do(ctxT(8*time.Second), func(n *server.Node) error { return n.Put(ctxT(2*time.Second), key, val, server.Session{}) }); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func get(t *testing.T, c *Cluster, key string) (string, bool) {
	t.Helper()
	var v string
	var ok bool
	err := c.Do(ctxT(8*time.Second), func(n *server.Node) error {
		var e error
		v, ok, e = n.Get(ctxT(2*time.Second), key, server.Linearizable)
		return e
	})
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return v, ok
}

// converged waits until every up node holds exactly the same data.
func converged(t *testing.T, c *Cluster, timeout time.Duration) map[string]string {
	t.Helper()
	var last map[string]string
	waitFor(t, "all running replicas to hold identical data", timeout, func() bool {
		var ref map[string]string
		for i, id := range c.UpIDs() {
			d := c.Node(id).Store().Dump()
			if i == 0 {
				ref = d
			} else if !reflect.DeepEqual(ref, d) {
				return false
			}
		}
		last = ref
		return true
	})
	return last
}

// watchElectionSafety fails the test if two different leaders are ever observed in the same term.
func watchElectionSafety(t *testing.T, c *Cluster) (stop func()) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		seen := map[uint64]uint64{} // term -> leader
		for {
			select {
			case <-done:
				return
			case <-time.After(2 * time.Millisecond):
			}
			for _, id := range c.UpIDs() {
				n := c.Node(id)
				if n == nil {
					continue
				}
				if st := n.Status(); st.Role == "leader" {
					if prev, ok := seen[st.Term]; ok && prev != st.ID {
						t.Errorf("ELECTION SAFETY VIOLATED: nodes %d and %d both led term %d", prev, st.ID, st.Term)
						return
					}
					seen[st.Term] = st.ID
				}
			}
		}
	}()
	return func() { close(done); wg.Wait() }
}

func TestSingleLeaderAndStableTerm(t *testing.T) {
	c := newCluster(t, 3, 0)
	stop := watchElectionSafety(t, c)
	defer stop()
	l, err := c.WaitLeader(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	term := c.Node(l).Status().Term
	time.Sleep(10 * et) // a healthy cluster must not keep holding elections
	if got := c.Leaders(); len(got) != 1 || got[0] != l {
		t.Fatalf("leadership changed in a healthy cluster: %v (was %d)", got, l)
	}
	if now := c.Node(l).Status().Term; now != term {
		t.Fatalf("term moved from %d to %d with no failures", term, now)
	}
}

func TestSingleNodeCluster(t *testing.T) {
	c := newCluster(t, 1, 0)
	if _, err := c.WaitLeader(3 * time.Second); err != nil {
		t.Fatal(err)
	}
	put(t, c, "a", "1")
	if v, ok := get(t, c, "a"); !ok || v != "1" {
		t.Fatalf("%q %v", v, ok)
	}
}

func TestReplicationAndLinearizableReads(t *testing.T) {
	c := newCluster(t, 3, 0)
	for i := 0; i < 50; i++ {
		put(t, c, fmt.Sprintf("k%02d", i), fmt.Sprintf("v%d", i))
	}
	for i := 0; i < 50; i++ {
		if v, ok := get(t, c, fmt.Sprintf("k%02d", i)); !ok || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("k%02d = %q (%v)", i, v, ok)
		}
	}
	data := converged(t, c, 5*time.Second)
	if len(data) != 50 {
		t.Fatalf("replicas hold %d keys, want 50", len(data))
	}
}

func TestFollowersRefuseToProposeOrServeLinearizableReads(t *testing.T) {
	c := newCluster(t, 3, 0)
	l, _ := c.WaitLeader(5 * time.Second)
	var follower uint64
	for _, id := range c.IDs {
		if id != l {
			follower = id
		}
	}
	waitFor(t, "follower to learn the leader", 3*time.Second, func() bool { return c.Node(follower).Status().Leader == l })
	var nl *raft.NotLeaderError
	if err := c.Node(follower).Put(ctxT(time.Second), "x", "1", server.Session{}); !errors.As(err, &nl) || nl.Leader != l {
		t.Fatalf("follower write: want NotLeader pointing at %d, got %v", l, err)
	}
	if _, _, err := c.Node(follower).Get(ctxT(time.Second), "x", server.Linearizable); !errors.As(err, &nl) {
		t.Fatalf("follower linearizable read must be refused, got %v", err)
	}
	if _, _, err := c.Node(follower).Get(ctxT(time.Second), "x", server.Stale); err != nil {
		t.Fatalf("stale reads are allowed on followers: %v", err)
	}
}

func TestLeaderCrashFailoverAndRejoin(t *testing.T) {
	c := newCluster(t, 3, 0)
	stop := watchElectionSafety(t, c)
	defer stop()
	put(t, c, "before", "1")
	old, _ := c.WaitLeader(5 * time.Second)

	c.Stop(old)
	nl, err := c.WaitLeader(5*time.Second, c.UpIDs()...)
	if err != nil || nl == old {
		t.Fatalf("no failover: %d %v", nl, err)
	}
	if v, ok := get(t, c, "before"); !ok || v != "1" {
		t.Fatalf("committed data lost in failover: %q %v", v, ok)
	}
	put(t, c, "after", "2")

	if err := c.Start(old); err != nil { // the old leader recovers from its disk and catches up
		t.Fatal(err)
	}
	waitFor(t, "old leader to catch up", 5*time.Second, func() bool {
		v1, _ := c.Node(old).Store().Get("before")
		v2, _ := c.Node(old).Store().Get("after")
		return v1 == "1" && v2 == "2"
	})
	if st := c.Node(old).Status(); st.Role == "leader" {
		t.Fatalf("restarted node must rejoin as a follower, is %s", st.Role)
	}
	converged(t, c, 5*time.Second)
}

func TestNoProgressWithoutMajorityThenRecovers(t *testing.T) {
	c := newCluster(t, 3, 0)
	put(t, c, "safe", "yes")
	l, _ := c.WaitLeader(5 * time.Second)
	var others []uint64
	for _, id := range c.IDs {
		if id != l {
			others = append(others, id)
		}
	}
	c.Stop(others[0])
	c.Stop(others[1])

	// With 1 of 3 nodes alive nothing can commit: the write must not succeed.
	err := c.Node(l).Put(ctxT(700*time.Millisecond), "doomed", "x", server.Session{})
	if err == nil {
		t.Fatal("a write succeeded without a majority")
	}
	waitFor(t, "isolated leader to step down", 3*time.Second, func() bool { return c.Node(l).Status().Role != "leader" })

	if err := c.Start(others[0]); err != nil {
		t.Fatal(err)
	}
	put(t, c, "recovered", "yes") // majority is back: progress resumes
	if v, ok := get(t, c, "safe"); !ok || v != "yes" {
		t.Fatal("data committed before the outage was lost")
	}
}

func TestPartitionedLeaderCannotServeAndItsGhostWriteVanishes(t *testing.T) {
	c := newCluster(t, 5, 0)
	stop := watchElectionSafety(t, c)
	defer stop()
	put(t, c, "stable", "1")
	old, _ := c.WaitLeader(5 * time.Second)

	c.Net.Isolate(old, c.IDs) // the leader is cut off from everyone (a minority of 1)

	// Reads first: right after the cut the old leader still BELIEVES it leads. A linearizable read
	// must not be served from its local state, because the other side may already have moved on.
	if _, _, err := c.Node(old).Get(ctxT(600*time.Millisecond), "stable", server.Linearizable); err == nil {
		t.Fatal("isolated leader served a linearizable read (it could be stale)")
	}
	// It cannot commit anything either.
	if err := c.Node(old).Put(ctxT(500*time.Millisecond), "ghost", "boo", server.Session{}); err == nil {
		t.Fatal("isolated leader committed a write")
	}

	var rest []uint64
	for _, id := range c.IDs {
		if id != old {
			rest = append(rest, id)
		}
	}
	nl, err := c.WaitLeader(5*time.Second, rest...)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Node(nl).Put(ctxT(3*time.Second), "majority", "wrote", server.Session{}); err != nil {
		t.Fatalf("the majority side must keep working: %v", err)
	}

	c.Net.Heal()
	waitFor(t, "old leader to rejoin and converge", 8*time.Second, func() bool {
		v, ok := c.Node(old).Store().Get("majority")
		return ok && v == "wrote" && c.Node(old).Status().Role == "follower"
	})
	data := converged(t, c, 8*time.Second)
	if _, ok := data["ghost"]; ok {
		t.Fatal("a write that was never committed appeared after the partition healed")
	}
	if data["stable"] != "1" || data["majority"] != "wrote" {
		t.Fatalf("%v", data)
	}
}

func TestPreVotePreventsTermInflationFromIsolatedNode(t *testing.T) {
	c := newCluster(t, 3, 0)
	l, _ := c.WaitLeader(5 * time.Second)
	var f uint64
	for _, id := range c.IDs {
		if id != l {
			f = id
		}
	}
	termBefore := c.Node(l).Status().Term

	c.Net.Isolate(f, c.IDs)
	time.Sleep(15 * et) // the isolated node times out over and over
	if got := c.Node(f).Status().Term; got != termBefore {
		t.Fatalf("isolated node inflated its term from %d to %d (Pre-Vote should prevent this)", termBefore, got)
	}

	c.Net.Heal()
	time.Sleep(6 * et)
	if got := c.Leaders(); len(got) != 1 || got[0] != l {
		t.Fatalf("rejoining node disrupted the cluster: leaders %v, expected only %d", got, l)
	}
	if got := c.Node(l).Status().Term; got != termBefore {
		t.Fatalf("cluster term moved from %d to %d when an isolated node rejoined", termBefore, got)
	}
	if st := c.Node(f).Status(); st.Role != "follower" || st.Leader != l {
		t.Fatalf("rejoined node: %+v", st)
	}
}

func TestSnapshotsCompactLogAndCatchUpLaggingFollower(t *testing.T) {
	c := newCluster(t, 3, 20)
	l, _ := c.WaitLeader(5 * time.Second)
	var f uint64
	for _, id := range c.IDs {
		if id != l {
			f = id
		}
	}
	put(t, c, "early", "1")
	c.Stop(f)

	for i := 0; i < 200; i++ {
		put(t, c, fmt.Sprintf("k%03d", i), "v")
	}
	if cur, _ := c.WaitLeader(5 * time.Second); cur != 0 {
		l = cur
	}
	st := c.Node(l).Status()
	if st.SnapshotIndex == 0 || st.LogEntries > 100 {
		t.Fatalf("log was not compacted: %+v", st)
	}

	if err := c.Start(f); err != nil { // far behind and the entries it needs no longer exist
		t.Fatal(err)
	}
	waitFor(t, "lagging follower to catch up via InstallSnapshot", 8*time.Second, func() bool {
		return c.Node(f).Store().Len() == 201
	})
	if c.Node(f).Status().SnapshotIndex == 0 {
		t.Fatal("follower caught up without a snapshot, which the leader no longer had the log for")
	}
	converged(t, c, 5*time.Second)
}

func TestFullClusterRestartRecoversEverythingFromDisk(t *testing.T) {
	c := newCluster(t, 3, 30)
	for i := 0; i < 120; i++ { // enough to snapshot several times: restart uses snapshot + log tail
		put(t, c, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%d", i))
	}
	termBefore := uint64(0)
	if l, _ := c.WaitLeader(3 * time.Second); l != 0 {
		termBefore = c.Node(l).Status().Term
	}
	for _, id := range c.IDs {
		c.Stop(id)
	}
	if err := c.StartAll(); err != nil {
		t.Fatal(err)
	}
	l, err := c.WaitLeader(8 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if c.Node(l).Status().Term <= termBefore {
		t.Fatalf("terms must never go backwards across a restart: %d then %d", termBefore, c.Node(l).Status().Term)
	}
	for i := 0; i < 120; i++ {
		if v, ok := get(t, c, fmt.Sprintf("k%03d", i)); !ok || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("k%03d lost across restart: %q %v", i, v, ok)
		}
	}
	converged(t, c, 5*time.Second)
}

func TestExactlyOnceDespiteRetriesAndFailover(t *testing.T) {
	c := newCluster(t, 3, 0)
	s := server.Session{ClientID: "client-A", Seq: 1}
	incr := func(s server.Session) int64 {
		var n int64
		err := c.Do(ctxT(8*time.Second), func(nd *server.Node) (e error) { n, e = nd.Incr(ctxT(2*time.Second), "ctr", 1, s); return })
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	for i := 0; i < 5; i++ { // the same request delivered five times
		if n := incr(s); n != 1 {
			t.Fatalf("retry %d returned %d: the increment was applied again", i, n)
		}
	}
	s.Seq = 2
	if n := incr(s); n != 2 {
		t.Fatalf("new request: %d", n)
	}

	s.Seq = 3 // retry across a leader change
	old, _ := c.WaitLeader(3 * time.Second)
	_ = c.Node(old).Raft() // issue once, then lose the leader, then retry the same request
	incr(s)
	c.Stop(old)
	if _, err := c.WaitLeader(5*time.Second, c.UpIDs()...); err != nil {
		t.Fatal(err)
	}
	if n := incr(s); n != 3 {
		t.Fatalf("retry after failover returned %d, want 3 (applied exactly once)", n)
	}
	if v, _ := get(t, c, "ctr"); v != "3" {
		t.Fatalf("counter = %s, want 3", v)
	}
}

func TestConcurrentClientsGetExactTotals(t *testing.T) {
	c := newCluster(t, 3, 50)
	const workers, each = 8, 25
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 1; i <= each; i++ {
				s := server.Session{ClientID: fmt.Sprintf("w%d", w), Seq: uint64(i)}
				if err := c.Do(ctxT(15*time.Second), func(n *server.Node) error {
					_, e := n.Incr(ctxT(3*time.Second), "total", 1, s)
					return e
				}); err != nil {
					t.Errorf("worker %d: %v", w, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if v, _ := get(t, c, "total"); v != fmt.Sprint(workers*each) {
		t.Fatalf("total = %s, want %d", v, workers*each)
	}
	converged(t, c, 5*time.Second)
}

// A write accepted by a leader that is then cut off sits uncommitted in its log. When a new
// leader overwrites that slot, the waiting client must get an error, never a false "success".
func TestWriteOverwrittenByNewLeaderIsNeverAcknowledged(t *testing.T) {
	c := newCluster(t, 3, 0)
	old, _ := c.WaitLeader(5 * time.Second)
	put(t, c, "warmup", "1")
	c.Net.Isolate(old, c.IDs)

	errCh := make(chan error, 1)
	go func() { errCh <- c.Node(old).Put(ctxT(10*time.Second), "lost", "x", server.Session{}) }()
	time.Sleep(60 * time.Millisecond) // the entry is now in the isolated leader's log, uncommitted

	var rest []uint64
	for _, id := range c.IDs {
		if id != old {
			rest = append(rest, id)
		}
	}
	nl, err := c.WaitLeader(5*time.Second, rest...)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ { // the new leader fills the very log slots the old leader's entry occupied
		if err := c.Node(nl).Put(ctxT(3*time.Second), fmt.Sprintf("new%d", i), "v", server.Session{}); err != nil {
			t.Fatal(err)
		}
	}
	c.Net.Heal()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("the cut-off leader acknowledged a write that the new leader overwrote: an acknowledged write was LOST")
		}
		var nle *raft.NotLeaderError
		if !errors.Is(err, raft.ErrLeadershipLost) && !errors.As(err, &nle) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the client was never told the outcome")
	}
	data := converged(t, c, 8*time.Second)
	if _, ok := data["lost"]; ok {
		t.Fatal("an overwritten write resurfaced")
	}
}
