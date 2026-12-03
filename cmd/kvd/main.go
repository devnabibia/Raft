// kvd is one node of the replicated key-value store.
//
//	kvd -id 1 -peers 1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003 -data data/node1
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/devnabibia/Raft/internal/server"
	"github.com/devnabibia/Raft/internal/transport"
)

const minClusterSecretBytes = 32

func validateClusterSecret(secret string) error {
	if len([]byte(secret)) < minClusterSecretBytes {
		return fmt.Errorf("cluster secret must be at least %d bytes; set KV_CLUSTER_SECRET (or -secret)", minClusterSecretBytes)
	}
	return nil
}

func parsePeers(s string) (map[uint64]string, error) {
	peers := map[uint64]string{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		n, err := strconv.ParseUint(strings.TrimSpace(id), 10, 64)
		if !ok || err != nil || n == 0 || strings.TrimSpace(addr) == "" {
			return nil, fmt.Errorf("bad peer %q (want id=host:port)", part)
		}
		if _, dup := peers[n]; dup {
			return nil, fmt.Errorf("duplicate peer id %d", n)
		}
		peers[n] = strings.TrimSpace(addr)
	}
	if len(peers) == 0 {
		return nil, errors.New("-peers is required, e.g. 1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003")
	}
	return peers, nil
}

func main() {
	var (
		id          = flag.Uint64("id", 0, "this node's id (must appear in -peers)")
		peersFlag   = flag.String("peers", os.Getenv("KV_PEERS"), "all nodes: id=host:port,id=host:port,...")
		listen      = flag.String("addr", "", "address to listen on (default: this node's address from -peers)")
		dataDir     = flag.String("data", "", "data directory (default: data/node<id>)")
		secret      = flag.String("secret", os.Getenv("KV_CLUSTER_SECRET"), "shared secret protecting node-to-node RPCs (prefer KV_CLUSTER_SECRET)")
		clientToken = os.Getenv("KV_CLIENT_TOKEN")
		heartbeat   = flag.Duration("heartbeat", 50*time.Millisecond, "leader heartbeat interval")
		election    = flag.Duration("election", 300*time.Millisecond, "base election timeout (actual is random in [T,2T))")
		snapEvery   = flag.Int("snapshot-every", 1000, "take a snapshot after this many applied entries (0 = never)")
		verbose     = flag.Bool("v", false, "debug logging")
	)
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	fail := func(msg string, err error) {
		log.Error(msg, "err", err)
		os.Exit(1)
	}

	peers, err := parsePeers(*peersFlag)
	if err != nil {
		fail("bad configuration", err)
	}
	if err := validateClusterSecret(*secret); err != nil {
		fail("insecure cluster configuration", err)
	}
	if err := server.ValidateClientToken(clientToken); err != nil {
		fail("insecure client API configuration", err)
	}
	self, ok := peers[*id]
	if !ok {
		fail("bad configuration", fmt.Errorf("-id %d is not listed in -peers", *id))
	}
	if *listen == "" {
		*listen = self
	}
	if *dataDir == "" {
		*dataDir = fmt.Sprintf("data/node%d", *id)
	}

	ids := make([]uint64, 0, len(peers))
	for pid := range peers {
		ids = append(ids, pid)
	}
	node, err := server.Open(server.Options{
		ID: *id, Peers: ids, Dir: *dataDir, Transport: transport.NewHTTP(peers, *secret),
		HeartbeatInterval: *heartbeat, ElectionTimeout: *election, SnapshotThreshold: *snapEvery, Logger: log,
	})
	if err != nil {
		fail("cannot start node", err)
	}

	api := &server.API{Node: node, Peers: peers}
	root := http.NewServeMux()
	root.Handle("/raft/", transport.Handler(node.Raft(), *secret))
	root.Handle("/", server.RequireBearerToken(clientToken, api.Handler()))
	srv := &http.Server{
		Addr: *listen, Handler: root,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    1 << 20,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		log.Info("shutting down")
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()

	log.Info("node starting", "id", *id, "addr", *listen, "cluster_size", len(peers), "data", *dataDir)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		_ = node.Close()
		fail("http server failed", err)
	}
	if err := node.Close(); err != nil {
		fail("error while closing", err)
	}
	log.Info("stopped cleanly")
}
