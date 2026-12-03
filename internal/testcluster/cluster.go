// Package testcluster runs an in-process Raft cluster over the simulated network.
// Nodes keep their data on real disk, so a "crash" followed by a restart exercises
// true recovery from the write-ahead log and snapshots. Used by the tests and the demo.
package testcluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/devnabibia/Raft/internal/raft"
	"github.com/devnabibia/Raft/internal/server"
	"github.com/devnabibia/Raft/internal/simnet"
)

type Config struct {
	Heartbeat         time.Duration
	Election          time.Duration
	SnapshotThreshold int
	Logger            *slog.Logger
}

type Cluster struct {
	Net *simnet.Network
	IDs []uint64

	dir   string
	cfg   Config
	mu    sync.Mutex
	nodes map[uint64]*server.Node
}

func New(dir string, n int, cfg Config) *Cluster {
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	return &Cluster{Net: simnet.New(), IDs: ids, dir: dir, cfg: cfg, nodes: map[uint64]*server.Node{}}
}

// Start boots (or reboots after a crash) node id from whatever is on its disk.
func (c *Cluster) Start(id uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nodes[id] != nil {
		return fmt.Errorf("node %d is already running", id)
	}
	n, err := server.Open(server.Options{
		ID: id, Peers: c.IDs, Dir: filepath.Join(c.dir, fmt.Sprintf("node-%d", id)),
		Transport: c.Net.Transport(id), HeartbeatInterval: c.cfg.Heartbeat, ElectionTimeout: c.cfg.Election,
		SnapshotThreshold: c.cfg.SnapshotThreshold, Logger: c.cfg.Logger,
	})
	if err != nil {
		return err
	}
	c.nodes[id] = n
	c.Net.Register(id, n.Raft())
	return nil
}

func (c *Cluster) StartAll() error {
	for _, id := range c.IDs {
		if err := c.Start(id); err != nil {
			return err
		}
	}
	return nil
}

// Stop crashes node id: it vanishes from the network and its goroutines halt. No goodbye.
func (c *Cluster) Stop(id uint64) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n == nil {
		return
	}
	c.Net.Unregister(id)
	_ = n.Close()
}

func (c *Cluster) Close() {
	for _, id := range c.IDs {
		c.Stop(id)
	}
}

func (c *Cluster) Node(id uint64) *server.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *Cluster) Up(id uint64) bool { return c.Node(id) != nil }

func (c *Cluster) UpIDs() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []uint64
	for _, id := range c.IDs {
		if c.nodes[id] != nil {
			out = append(out, id)
		}
	}
	return out
}

// Leaders returns the up nodes that currently believe they are leader, best (highest term) first.
func (c *Cluster) Leaders() []uint64 {
	type lt struct{ id, term uint64 }
	var ls []lt
	for _, id := range c.UpIDs() {
		if n := c.Node(id); n != nil {
			if st := n.Status(); st.Role == "leader" {
				ls = append(ls, lt{id, st.Term})
			}
		}
	}
	sort.Slice(ls, func(i, j int) bool { return ls[i].term > ls[j].term })
	out := make([]uint64, len(ls))
	for i, l := range ls {
		out[i] = l.id
	}
	return out
}

// WaitLeader waits for a leader among the given nodes (all up nodes if none given) and returns it.
func (c *Cluster) WaitLeader(timeout time.Duration, among ...uint64) (uint64, error) {
	allowed := map[uint64]bool{}
	for _, id := range among {
		allowed[id] = true
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, id := range c.Leaders() {
			if len(allowed) == 0 || allowed[id] {
				return id, nil
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return 0, errors.New("no leader elected in time")
}

// Do runs fn against the cluster, following "not the leader" hints, until it
// succeeds, fails with a non-redirect error, or ctx ends.
func (c *Cluster) Do(ctx context.Context, fn func(n *server.Node) error) error {
	var hint uint64
	i := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ids := c.UpIDs()
		if len(ids) == 0 {
			return errors.New("all nodes are down")
		}
		id := hint
		if id == 0 || !c.Up(id) {
			id = ids[i%len(ids)]
			i++
		}
		n := c.Node(id)
		if n == nil {
			continue
		}
		err := fn(n)
		var nl *raft.NotLeaderError
		if errors.As(err, &nl) {
			hint = nl.Leader
			time.Sleep(5 * time.Millisecond)
			continue
		}
		return err
	}
}
