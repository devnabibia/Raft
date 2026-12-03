// raftdemo runs a whole Raft cluster inside one process so you can break it by hand:
// kill nodes, cut the network, and watch leaders get elected and data stay safe.
//
//	go run ./cmd/raftdemo            (type "help" at the prompt)
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/devnabibia/Raft/internal/raft"
	"github.com/devnabibia/Raft/internal/server"
	"github.com/devnabibia/Raft/internal/testcluster"
)

const help = `
Data commands (they find the leader automatically):
  put <key> <value...>         write
  get <key>                    linearizable read (always up to date, goes through the leader)
  sget <node> <key>            STALE read straight from one node (may lag behind!)
  del <key>                    delete
  incr <key> [n]               atomic counter
  cas <key> <old|-> <new>      compare-and-swap ("-" means: only if the key is absent)

Break things:
  kill <node|leader>           crash a node (it loses everything in memory, keeps its disk)
  start <node>                 restart a crashed node (it recovers from its disk)
  isolate <node|leader>        cut one node off from all the others
  partition 1,2 | 3,4,5        split the cluster into groups that cannot talk to each other
  cut <a> <b>                  cut just one link
  drop <0..1>                  randomly lose this fraction of all messages
  heal                         repair the network

Look:
  status                       every node's role, term and log
  wait                         wait until a leader exists
  sleep <ms>                   pause (useful in scripts)
  help, quit
`

type eventLog struct {
	mu    *sync.Mutex
	w     io.Writer
	attrs []slog.Attr
}

var shown = map[string]bool{
	"became leader": true, "starting election": true, "stepping down": true,
	"lost contact with a majority, stepping down": true,
	"installed snapshot from leader":              true, "log compacted": true,
}

func (h eventLog) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelInfo }
func (h eventLog) Handle(_ context.Context, r slog.Record) error {
	if !shown[r.Message] {
		return nil
	}
	var b strings.Builder
	node := ""
	add := func(a slog.Attr) {
		if a.Key == "node" {
			node = a.Value.String()
			return
		}
		fmt.Fprintf(&b, " %s=%s", a.Key, a.Value)
	}
	for _, a := range h.attrs {
		add(a)
	}
	r.Attrs(func(a slog.Attr) bool { add(a); return true })
	h.mu.Lock()
	fmt.Fprintf(h.w, "      · node %s: %s%s\n", node, r.Message, b.String())
	h.mu.Unlock()
	return nil
}
func (h eventLog) WithAttrs(as []slog.Attr) slog.Handler {
	h.attrs = append(append([]slog.Attr(nil), h.attrs...), as...)
	return h
}
func (h eventLog) WithGroup(string) slog.Handler { return h }

type demo struct {
	c       *testcluster.Cluster
	out     io.Writer
	seq     uint64
	network string
}

func (d *demo) printf(f string, a ...any) { fmt.Fprintf(d.out, f, a...) }

func (d *demo) nodeID(s string) (uint64, bool) {
	if s == "leader" { // handy shorthand: "kill leader", "isolate leader"
		if ls := d.c.Leaders(); len(ls) > 0 {
			return ls[0], true
		}
		d.printf("  there is no leader right now\n")
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || n == 0 || int(n) > len(d.c.IDs) {
		d.printf("  no such node %q (nodes are 1..%d)\n", s, len(d.c.IDs))
		return 0, false
	}
	return n, true
}

// run executes fn against the cluster, following leader hints. Retries reuse one session,
// so even a resent request is applied only once.
func (d *demo) run(fn func(n *server.Node, s server.Session) error) {
	d.seq++
	sess := server.Session{ClientID: "demo", Seq: d.seq}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.c.Do(ctx, func(n *server.Node) error { return fn(n, sess) }); err != nil {
		d.printf("  ✗ failed: %v\n", friendly(err))
	}
}

func friendly(err error) string {
	var nl *raft.NotLeaderError
	switch {
	case errors.As(err, &nl):
		return "no leader available"
	case errors.Is(err, context.DeadlineExceeded):
		return "timed out: no majority of nodes can talk to each other, so nothing can be committed (this is Raft protecting your data)"
	}
	return err.Error()
}

func (d *demo) status() {
	d.printf("  network: %s\n", d.network)
	d.printf("  %-5s %-6s %-14s %5s %7s %7s %8s %5s %5s\n", "NODE", "STATE", "ROLE", "TERM", "LEADER", "COMMIT", "APPLIED", "LOG", "SNAP")
	for _, id := range d.c.IDs {
		n := d.c.Node(id)
		if n == nil {
			d.printf("  %-5d DOWN\n", id)
			continue
		}
		st := n.Status()
		leader := "-"
		if st.Leader != 0 {
			leader = strconv.FormatUint(st.Leader, 10)
		}
		d.printf("  %-5d up     %-14s %5d %7s %7d %8d %5d %5d   keys=%d\n", id, st.Role, st.Term, leader, st.CommitIndex, st.Applied, st.LogEntries, st.SnapshotIndex, n.Store().Len())
	}
}

func (d *demo) exec(line string) (quit bool) {
	f := strings.Fields(line)
	if len(f) == 0 {
		return false
	}
	ctx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 1500*time.Millisecond)
	}
	switch f[0] {
	case "help", "?":
		d.printf("%s", help)
	case "quit", "exit":
		return true
	case "status", "s":
		d.status()
	case "put":
		if len(f) < 3 {
			d.printf("  usage: put <key> <value>\n")
			return
		}
		val := strings.Join(f[2:], " ")
		d.run(func(n *server.Node, s server.Session) error {
			c, cancel := ctx()
			defer cancel()
			err := n.Put(c, f[1], val, s)
			if err == nil {
				d.printf("  ✓ %s = %q   (committed through leader node %d)\n", f[1], val, n.ID())
			}
			return err
		})
	case "get":
		if len(f) != 2 {
			d.printf("  usage: get <key>\n")
			return
		}
		d.run(func(n *server.Node, _ server.Session) error {
			c, cancel := ctx()
			defer cancel()
			v, ok, err := n.Get(c, f[1], server.Linearizable)
			if err == nil {
				if ok {
					d.printf("  ✓ %s = %q   (linearizable read via leader node %d)\n", f[1], v, n.ID())
				} else {
					d.printf("  ✓ %s not found   (linearizable read via leader node %d)\n", f[1], n.ID())
				}
			}
			return err
		})
	case "sget":
		if len(f) != 3 {
			d.printf("  usage: sget <node> <key>\n")
			return
		}
		id, ok := d.nodeID(f[1])
		if !ok {
			return
		}
		n := d.c.Node(id)
		if n == nil {
			d.printf("  node %d is down\n", id)
			return
		}
		v, found, _ := n.Get(context.Background(), f[2], server.Stale)
		if found {
			d.printf("  node %d says %s = %q   (stale read: whatever this node has applied so far)\n", id, f[2], v)
		} else {
			d.printf("  node %d has no %s   (stale read)\n", id, f[2])
		}
	case "del":
		if len(f) != 2 {
			d.printf("  usage: del <key>\n")
			return
		}
		d.run(func(n *server.Node, s server.Session) error {
			c, cancel := ctx()
			defer cancel()
			ex, err := n.Delete(c, f[1], s)
			if err == nil {
				d.printf("  ✓ deleted %s (existed: %v)\n", f[1], ex)
			}
			return err
		})
	case "incr":
		if len(f) < 2 {
			d.printf("  usage: incr <key> [n]\n")
			return
		}
		delta := int64(1)
		if len(f) > 2 {
			v, err := strconv.ParseInt(f[2], 10, 64)
			if err != nil {
				d.printf("  n must be an integer\n")
				return
			}
			delta = v
		}
		d.run(func(n *server.Node, s server.Session) error {
			c, cancel := ctx()
			defer cancel()
			v, err := n.Incr(c, f[1], delta, s)
			if err == nil {
				d.printf("  ✓ %s = %d\n", f[1], v)
			}
			return err
		})
	case "cas":
		if len(f) != 4 {
			d.printf("  usage: cas <key> <old|-> <new>\n")
			return
		}
		var expect *string
		if f[2] != "-" {
			expect = &f[2]
		}
		d.run(func(n *server.Node, s server.Session) error {
			c, cancel := ctx()
			defer cancel()
			ok, err := n.CAS(c, f[1], expect, f[3], s)
			if err == nil {
				d.printf("  ✓ swapped: %v\n", ok)
			}
			return err
		})
	case "kill":
		if len(f) != 2 {
			d.printf("  usage: kill <node>\n")
			return
		}
		if id, ok := d.nodeID(f[1]); ok {
			if !d.c.Up(id) {
				d.printf("  node %d is already down\n", id)
				return
			}
			d.c.Stop(id)
			d.printf("  ☠ node %d crashed\n", id)
		}
	case "start":
		if len(f) != 2 {
			d.printf("  usage: start <node>\n")
			return
		}
		if id, ok := d.nodeID(f[1]); ok {
			if d.c.Up(id) {
				d.printf("  node %d is already running\n", id)
				return
			}
			if err := d.c.Start(id); err != nil {
				d.printf("  ✗ %v\n", err)
				return
			}
			d.printf("  ↻ node %d restarted from its disk\n", id)
		}
	case "isolate":
		if len(f) != 2 {
			d.printf("  usage: isolate <node>\n")
			return
		}
		if id, ok := d.nodeID(f[1]); ok {
			d.c.Net.Isolate(id, d.c.IDs)
			d.network = fmt.Sprintf("node %d isolated", id)
			d.printf("  ✂ node %d is cut off from the rest\n", id)
		}
	case "cut":
		if len(f) != 3 {
			d.printf("  usage: cut <a> <b>\n")
			return
		}
		a, ok1 := d.nodeID(f[1])
		b, ok2 := d.nodeID(f[2])
		if ok1 && ok2 {
			d.c.Net.Cut(a, b)
			d.network = "some links cut"
			d.printf("  ✂ link %d <-> %d cut\n", a, b)
		}
	case "partition":
		groups := strings.Split(strings.Join(f[1:], " "), "|")
		var parsed [][]uint64
		for _, g := range groups {
			var grp []uint64
			for _, s := range strings.FieldsFunc(g, func(r rune) bool { return r == ',' || r == ' ' }) {
				id, ok := d.nodeID(s)
				if !ok {
					return
				}
				grp = append(grp, id)
			}
			if len(grp) > 0 {
				parsed = append(parsed, grp)
			}
		}
		if len(parsed) < 2 {
			d.printf("  usage: partition 1,2 | 3,4,5\n")
			return
		}
		d.c.Net.Partition(parsed...)
		d.network = "partitioned " + strings.TrimSpace(strings.Join(f[1:], " "))
		d.printf("  ✂ network split: %v\n", parsed)
	case "drop":
		if len(f) != 2 {
			d.printf("  usage: drop <0..1>\n")
			return
		}
		p, err := strconv.ParseFloat(f[1], 64)
		if err != nil || p < 0 || p > 1 {
			d.printf("  drop takes a number between 0 and 1\n")
			return
		}
		d.c.Net.SetDropRate(p)
		d.printf("  ✂ now losing %.0f%% of all messages\n", p*100)
	case "heal":
		d.c.Net.Heal()
		d.network = "healthy"
		d.printf("  ✚ network healed\n")
	case "wait":
		if id, err := d.c.WaitLeader(5 * time.Second); err != nil {
			d.printf("  ✗ no leader after 5s (is a majority of the cluster reachable?)\n")
		} else {
			d.printf("  node %d is the leader\n", id)
		}
	case "sleep":
		if len(f) == 2 {
			if ms, err := strconv.Atoi(f[1]); err == nil {
				time.Sleep(time.Duration(ms) * time.Millisecond)
			}
		}
	default:
		d.printf("  unknown command %q (type help)\n", f[0])
	}
	return false
}

func main() {
	nodes := flag.Int("n", 3, "number of nodes (3 or 5 are good choices)")
	dir := flag.String("dir", "", "data directory (default: a temporary one)")
	keep := flag.Bool("keep", false, "keep the data directory on exit")
	quiet := flag.Bool("quiet", false, "do not print Raft events (elections etc.)")
	snap := flag.Int("snapshot-every", 20, "snapshot after this many applied entries (small, to show compaction)")
	flag.Parse()
	if *nodes < 1 || *nodes > 9 {
		fmt.Fprintln(os.Stderr, "-n must be between 1 and 9")
		os.Exit(2)
	}

	if *dir == "" {
		d, err := os.MkdirTemp("", "raftdemo-")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		*dir = d
		if !*keep {
			defer os.RemoveAll(d)
		}
	}

	var mu sync.Mutex
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if !*quiet {
		logger = slog.New(eventLog{mu: &mu, w: os.Stdout})
	}
	c := testcluster.New(*dir, *nodes, testcluster.Config{
		Heartbeat: 50 * time.Millisecond, Election: 300 * time.Millisecond, SnapshotThreshold: *snap, Logger: logger,
	})
	if err := c.StartAll(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer c.Close()

	d := &demo{c: c, out: os.Stdout, network: "healthy"}
	fmt.Printf("raftdemo: %d-node Raft cluster running in this process (data in %s)\n", *nodes, *dir)
	fmt.Println("Type 'help' for commands. Try:  put x 1 | kill leader | wait | get x | partition 1 | 2,3")
	if id, err := c.WaitLeader(5 * time.Second); err == nil {
		fmt.Printf("node %d was elected leader.\n", id)
	}

	interactive := false
	if st, err := os.Stdin.Stat(); err == nil && st.Mode()&os.ModeCharDevice != 0 {
		interactive = true
	}
	sc := bufio.NewScanner(os.Stdin)
	for {
		if interactive {
			fmt.Print("raft> ")
		}
		if !sc.Scan() {
			return
		}
		line := strings.TrimSpace(sc.Text())
		if !interactive && line != "" {
			fmt.Printf("raft> %s\n", line)
		}
		if d.exec(line) {
			return
		}
	}
}
