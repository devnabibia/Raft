package testcluster

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/devnabibia/Raft/internal/lincheck"
	"github.com/devnabibia/Raft/internal/raft"
	"github.com/devnabibia/Raft/internal/server"
)

// history records every client operation with real-time invoke/return stamps.
type history struct {
	mu  sync.Mutex
	t0  time.Time
	ops []lincheck.Op
}

func (h *history) now() int64 { return time.Since(h.t0).Nanoseconds() }

func (h *history) add(o lincheck.Op) {
	h.mu.Lock()
	o.ID = len(h.ops)
	h.ops = append(h.ops, o)
	h.mu.Unlock()
}

type chaosClient struct {
	id      int
	c       *Cluster
	h       *history
	rng     *rand.Rand
	hint    uint64
	seq     uint64
	lastVal map[string]*string // this client's view, used to make CAS preconditions realistic
}

// do performs one logical operation, retrying until it gets a definite answer or gives up.
// Retries reuse the same session (client id + sequence number), so the cluster applies the
// request at most once no matter how many times the network or a failover makes us resend it.
func (cl *chaosClient) do(op *lincheck.Op, patience time.Duration) {
	cl.seq++
	sess := server.Session{ClientID: fmt.Sprintf("chaos-%d", cl.id), Seq: cl.seq}
	op.Client = cl.id
	op.Start = cl.h.now()
	deadline := time.Now().Add(patience)
	for time.Now().Before(deadline) {
		ids := cl.c.UpIDs()
		if len(ids) == 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		id := cl.hint
		if id == 0 || !cl.c.Up(id) {
			id = ids[cl.rng.Intn(len(ids))]
		}
		n := cl.c.Node(id)
		if n == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
		err := cl.attempt(ctx, n, op, sess)
		cancel()
		if err == nil {
			op.Done, op.End = true, cl.h.now()
			cl.h.add(*op)
			return
		}
		var nl *raft.NotLeaderError
		if errors.As(err, &nl) { // refused before anything was appended: definitely not executed
			cl.hint = nl.Leader
			time.Sleep(4 * time.Millisecond)
			continue
		}
		cl.hint = 0 // timeout / leadership lost / node crashed: outcome unknown, so resend the same request
	}
	op.Done = false // gave up: we never learned the outcome
	cl.h.add(*op)
}

func (cl *chaosClient) attempt(ctx context.Context, n *server.Node, op *lincheck.Op, sess server.Session) (err error) {
	switch op.Kind {
	case lincheck.Put:
		return n.Put(ctx, op.Key, op.Value, sess)
	case lincheck.Get:
		var v string
		var ok bool
		v, ok, err = n.Get(ctx, op.Key, server.Linearizable)
		op.Found, op.Out = ok, v
		return err
	case lincheck.CAS:
		op.Swapped, err = n.CAS(ctx, op.Key, op.Expect, op.Value, sess)
		return err
	case lincheck.Delete:
		op.Found, err = n.Delete(ctx, op.Key, sess)
		return err
	}
	return fmt.Errorf("bad op")
}

func (cl *chaosClient) learn(op lincheck.Op) {
	if !op.Done {
		cl.lastVal[op.Key] = nil
		return
	}
	switch op.Kind {
	case lincheck.Get:
		if op.Found {
			v := op.Out
			cl.lastVal[op.Key] = &v
		} else {
			cl.lastVal[op.Key] = nil
		}
	case lincheck.Put:
		v := op.Value
		cl.lastVal[op.Key] = &v
	case lincheck.CAS:
		if op.Swapped {
			v := op.Value
			cl.lastVal[op.Key] = &v
		}
	case lincheck.Delete:
		cl.lastVal[op.Key] = nil
	}
}

type chaosStats struct{ crashes, restarts, isolations, partitions, heals, lossy int }

// chaos is the adversary: it keeps breaking things until told to stop.
func chaos(c *Cluster, rng *rand.Rand, stop <-chan struct{}, st *chaosStats) {
	maxDown := (len(c.IDs) - 1) / 2 // never kill a majority for good, so the cluster can always recover
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(25+rng.Intn(110)) * time.Millisecond):
		}
		up := c.UpIDs()
		down := len(c.IDs) - len(up)
		switch rng.Intn(7) {
		case 0, 1: // crash a random node (possibly the leader)
			if down < maxDown && len(up) > 0 {
				c.Stop(up[rng.Intn(len(up))])
				st.crashes++
			}
		case 2: // bring a crashed node back: it must recover from its own disk
			for _, id := range c.IDs {
				if !c.Up(id) {
					_ = c.Start(id)
					st.restarts++
					break
				}
			}
		case 3:
			c.Net.Isolate(c.IDs[rng.Intn(len(c.IDs))], c.IDs)
			st.isolations++
		case 4: // split into two groups
			perm := rng.Perm(len(c.IDs))
			k := 1 + rng.Intn(len(c.IDs)-1)
			var a, b []uint64
			for i, p := range perm {
				if i < k {
					a = append(a, c.IDs[p])
				} else {
					b = append(b, c.IDs[p])
				}
			}
			c.Net.Partition(a, b)
			st.partitions++
		case 5:
			c.Net.Heal()
			st.heals++
		case 6:
			c.Net.SetDropRate(0.15)
			st.lossy++
		}
	}
}

func runChaos(t *testing.T, name string, snapThreshold int, nodes int, dur time.Duration) {
	t.Run(name, func(t *testing.T) {
		seed := time.Now().UnixNano()
		t.Logf("seed %d", seed)
		rng := rand.New(rand.NewSource(seed))
		c := newCluster(t, nodes, snapThreshold)
		stopSafety := watchElectionSafety(t, c)

		const keys, perKeyBudget, clients = 14, 40, 5
		h := &history{t0: time.Now()}
		var budget [keys]atomic.Int32
		var wg sync.WaitGroup
		deadline := time.Now().Add(dur)

		for i := 0; i < clients; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				cl := &chaosClient{id: i, c: c, h: h, rng: rand.New(rand.NewSource(seed + int64(i))), lastVal: map[string]*string{}}
				for n := 0; time.Now().Before(deadline); n++ {
					k := cl.rng.Intn(keys)
					if budget[k].Add(1) > perKeyBudget {
						budget[k].Add(-1)
						allSpent := true
						for j := range budget {
							allSpent = allSpent && budget[j].Load() >= perKeyBudget
						}
						if allSpent {
							return
						}
						continue
					}
					op := lincheck.Op{Key: fmt.Sprintf("key%d", k)}
					switch r := cl.rng.Intn(10); {
					case r < 4:
						op.Kind, op.Value = lincheck.Put, fmt.Sprintf("c%d-%d", i, n)
					case r < 8:
						op.Kind = lincheck.Get
					case r < 9:
						op.Kind, op.Value, op.Expect = lincheck.CAS, fmt.Sprintf("c%d-%d", i, n), cl.lastVal[op.Key]
					default:
						op.Kind = lincheck.Delete
					}
					cl.do(&op, time.Duration(250+cl.rng.Intn(1500))*time.Millisecond) // short patience: some operations give up mid-chaos with an unknown outcome
					cl.learn(op)
					time.Sleep(time.Duration(15+cl.rng.Intn(50)) * time.Millisecond) // think time: keep the workload alive while things break
				}
			}(i)
		}

		stopChaos := make(chan struct{})
		var cwg sync.WaitGroup
		var st chaosStats
		cwg.Add(1)
		go func() { defer cwg.Done(); chaos(c, rng, stopChaos, &st) }()

		wg.Wait()
		close(stopChaos)
		cwg.Wait()

		// Heal everything, restart every node, and read each key back: the final state must
		// be explainable by the same history.
		c.Net.Heal()
		for _, id := range c.IDs {
			if !c.Up(id) {
				if err := c.Start(id); err != nil {
					t.Fatal(err)
				}
			}
		}
		if _, err := c.WaitLeader(10 * time.Second); err != nil {
			t.Fatalf("cluster did not recover after the chaos: %v", err)
		}
		final := &chaosClient{id: 99, c: c, h: h, rng: rng, lastVal: map[string]*string{}}
		for k := 0; k < keys; k++ {
			op := lincheck.Op{Key: fmt.Sprintf("key%d", k), Kind: lincheck.Get}
			final.do(&op, 10*time.Second)
			if !op.Done {
				t.Fatalf("final read of key%d never completed: the cluster did not recover", k)
			}
		}
		stopSafety()
		converged(t, c, 10*time.Second)

		var done, unknown int
		for _, o := range h.ops {
			if o.Done {
				done++
			} else {
				unknown++
			}
		}
		maxTerm := uint64(0)
		for _, id := range c.IDs {
			if tm := c.Node(id).Status().Term; tm > maxTerm {
				maxTerm = tm
			}
		}
		t.Logf("chaos: %d crashes, %d restarts, %d isolations, %d partitions, %d heals, %d lossy phases; highest term %d",
			st.crashes, st.restarts, st.isolations, st.partitions, st.heals, st.lossy, maxTerm)
		t.Logf("history: %d completed ops, %d with unknown outcome", done, unknown)

		if done < 60 {
			t.Fatalf("only %d operations completed: the test did not exercise the system enough to mean anything", done)
		}
		if broke := st.crashes + st.isolations + st.partitions; broke < 6 || maxTerm < 3 {
			t.Fatalf("the adversary was too gentle to prove anything: %d failures injected, highest term %d", broke, maxTerm)
		}
		res := lincheck.Check(h.ops)
		if res.Inconclusive {
			t.Fatalf("could not verify: %s", res.Message)
		}
		if !res.OK {
			t.Fatalf("LINEARIZABILITY VIOLATION found by the chaos test (seed %d):\n%s", seed, res.Message)
		}
	})
}

func TestChaosLinearizable(t *testing.T) {
	runChaos(t, "5 nodes, log only", 0, 5, 6*time.Second)
	runChaos(t, "5 nodes, aggressive snapshots", 10, 5, 6*time.Second)
	runChaos(t, "3 nodes", 25, 3, 6*time.Second)
}
