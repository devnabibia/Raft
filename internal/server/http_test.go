package server_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/devnabibia/Raft/client"
	"github.com/devnabibia/Raft/internal/server"
	"github.com/devnabibia/Raft/internal/transport"
)

const secret = "test-cluster-secret"

// httpCluster is a real cluster: separate nodes talking over real TCP sockets and the HTTP transport.
type httpCluster struct {
	t     *testing.T
	dir   string
	ids   []uint64
	addrs map[uint64]string
	snap  int

	mu    sync.Mutex
	nodes map[uint64]*server.Node
	srvs  map[uint64]*http.Server
}

func newHTTPCluster(t *testing.T, n, snapEvery int) *httpCluster {
	t.Helper()
	c := &httpCluster{t: t, dir: t.TempDir(), addrs: map[uint64]string{}, snap: snapEvery,
		nodes: map[uint64]*server.Node{}, srvs: map[uint64]*http.Server{}}
	lns := map[uint64]net.Listener{}
	for i := 1; i <= n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		id := uint64(i)
		c.ids = append(c.ids, id)
		c.addrs[id] = ln.Addr().String()
		lns[id] = ln
	}
	for _, id := range c.ids {
		c.start(id, lns[id])
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.kill(id)
		}
	})
	return c
}

func (c *httpCluster) start(id uint64, ln net.Listener) {
	c.t.Helper()
	if ln == nil {
		var err error
		for i := 0; i < 50; i++ { // the port may need a moment to be released
			if ln, err = net.Listen("tcp", c.addrs[id]); err == nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if err != nil {
			c.t.Fatal(err)
		}
	}
	node, err := server.Open(server.Options{
		ID: id, Peers: c.ids, Dir: filepath.Join(c.dir, fmt.Sprintf("n%d", id)),
		Transport: transport.NewHTTP(c.addrs, secret), HeartbeatInterval: 20 * time.Millisecond,
		ElectionTimeout: 200 * time.Millisecond, SnapshotThreshold: c.snap,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	api := &server.API{Node: node, Peers: c.addrs, Timeout: 3 * time.Second}
	root := http.NewServeMux()
	root.Handle("/raft/", transport.Handler(node.Raft(), secret))
	root.Handle("/", api.Handler())
	srv := &http.Server{Handler: root}
	go srv.Serve(ln)
	c.mu.Lock()
	c.nodes[id], c.srvs[id] = node, srv
	c.mu.Unlock()
}

func (c *httpCluster) kill(id uint64) {
	c.mu.Lock()
	n, s := c.nodes[id], c.srvs[id]
	delete(c.nodes, id)
	delete(c.srvs, id)
	c.mu.Unlock()
	if s != nil {
		s.Close()
	}
	if n != nil {
		_ = n.Close()
	}
}

func (c *httpCluster) addrList() []string {
	var out []string
	for _, id := range c.ids {
		out = append(out, c.addrs[id])
	}
	return out
}

func (c *httpCluster) leader(t *testing.T) uint64 {
	t.Helper()
	cl := client.New(c.addrList()...)
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			st, err := cl.Status(ctx, c.addrs[id])
			cancel()
			if err == nil && st.Role == "leader" {
				return st.ID
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader")
	return 0
}

func ctx5() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 10*time.Second)
}

func TestHTTPClusterEndToEndThroughAnyNode(t *testing.T) {
	c := newHTTPCluster(t, 3, 0)
	l := c.leader(t)
	var follower uint64
	for _, id := range c.ids {
		if id != l {
			follower = id
		}
	}
	cl := client.New(c.addrs[follower]) // knows ONLY a follower: must be redirected to the leader
	ctx, cancel := ctx5()
	defer cancel()

	if err := cl.Put(ctx, "greeting", "hello world"); err != nil {
		t.Fatal(err)
	}
	if v, err := cl.Get(ctx, "greeting"); err != nil || v != "hello world" {
		t.Fatalf("%q %v", v, err)
	}
	if err := cl.Put(ctx, "path/with/slashes and spaces", "x=1&y=2"); err != nil {
		t.Fatal(err)
	}
	if v, _ := cl.Get(ctx, "path/with/slashes and spaces"); v != "x=1&y=2" {
		t.Fatalf("awkward keys and values must round-trip, got %q", v)
	}
	if _, err := cl.Get(ctx, "missing"); !errors.Is(err, client.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}

	if n, err := cl.Incr(ctx, "hits", 5); err != nil || n != 5 {
		t.Fatalf("%d %v", n, err)
	}
	if n, _ := cl.Incr(ctx, "hits", -2); n != 3 {
		t.Fatalf("incr: %d", n)
	}
	var conflict *client.ErrConflict
	if _, err := cl.Incr(ctx, "greeting", 1); !errors.As(err, &conflict) {
		t.Fatalf("INCR on a non-number must be a conflict, got %v", err)
	}

	old := "hello world"
	if ok, err := cl.CompareAndSwap(ctx, "greeting", &old, "bonjour"); err != nil || !ok {
		t.Fatalf("%v %v", ok, err)
	}
	if ok, _ := cl.CompareAndSwap(ctx, "greeting", &old, "again"); ok {
		t.Fatal("cas with a stale expectation must fail")
	}
	if ok, _ := cl.CompareAndSwap(ctx, "fresh", nil, "created"); !ok {
		t.Fatal("create-if-absent should succeed")
	}
	if ok, _ := cl.CompareAndSwap(ctx, "fresh", nil, "again"); ok {
		t.Fatal("create-if-absent must fail when the key exists")
	}

	if existed, err := cl.Delete(ctx, "fresh"); err != nil || !existed {
		t.Fatalf("%v %v", existed, err)
	}
	if existed, _ := cl.Delete(ctx, "fresh"); existed {
		t.Fatal("second delete should report that nothing existed")
	}

	// A stale read from every node eventually shows the committed value.
	for _, id := range c.ids {
		id := id
		deadline := time.Now().Add(5 * time.Second)
		for {
			v, err := cl.GetStale(ctx, c.addrs[id], "greeting")
			if err == nil && v == "bonjour" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d never caught up: %q %v", id, v, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestHTTPFailoverAndRestart(t *testing.T) {
	c := newHTTPCluster(t, 3, 0)
	cl := client.New(c.addrList()...)
	ctx, cancel := ctx5()
	defer cancel()
	if err := cl.Put(ctx, "durable", "yes"); err != nil {
		t.Fatal(err)
	}

	l := c.leader(t)
	c.kill(l) // the leader process dies
	// The client rides out the election by itself.
	if err := cl.Put(ctx, "after-failover", "ok"); err != nil {
		t.Fatalf("write during/after failover: %v", err)
	}
	if v, err := cl.Get(ctx, "durable"); err != nil || v != "yes" {
		t.Fatalf("committed data lost: %q %v", v, err)
	}

	c.start(l, nil) // restart on the same address and data directory
	deadline := time.Now().Add(8 * time.Second)
	for {
		v, err := cl.GetStale(ctx, c.addrs[l], "after-failover")
		if err == nil && v == "ok" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node did not catch up: %q %v", v, err)
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func TestHTTPSnapshotTransferOverTheWire(t *testing.T) {
	c := newHTTPCluster(t, 3, 15)
	cl := client.New(c.addrList()...)
	ctx, cancel := ctx5()
	defer cancel()
	l := c.leader(t)
	var victim uint64
	for _, id := range c.ids {
		if id != l {
			victim = id
		}
	}
	c.kill(victim)
	for i := 0; i < 120; i++ {
		if err := cl.Put(ctx, fmt.Sprintf("k%03d", i), strings.Repeat("v", 50)); err != nil {
			t.Fatal(err)
		}
	}
	c.start(victim, nil) // its needed log entries were compacted away: it must receive a snapshot over HTTP
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := cl.Status(ctx, c.addrs[victim])
		v, gerr := cl.GetStale(ctx, c.addrs[victim], "k119")
		if err == nil && gerr == nil && v != "" && st.SnapshotIndex > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("snapshot never arrived: %+v %v", st, gerr)
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func rawDo(t *testing.T, method, url string, body string, headers map[string]string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Timeout: 8 * time.Second}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestHTTPExactlyOnceViaHeaders(t *testing.T) {
	c := newHTTPCluster(t, 3, 0)
	l := c.leader(t)
	base := "http://" + c.addrs[l]
	h := map[string]string{"X-Client-Id": "tester", "X-Seq": "1"}
	for i := 0; i < 4; i++ { // the same request sent four times
		code, body := rawDo(t, "POST", base+"/incr/counter?delta=1", "", h)
		if code != 200 || !strings.Contains(body, `"value":1`) {
			t.Fatalf("attempt %d: %d %s (a retry must return the original result, not increment again)", i, code, body)
		}
	}
	h["X-Seq"] = "2"
	if _, body := rawDo(t, "POST", base+"/incr/counter?delta=1", "", h); !strings.Contains(body, `"value":2`) {
		t.Fatalf("a new request must increment: %s", body)
	}
}

func TestHTTPInputValidationAndAuth(t *testing.T) {
	c := newHTTPCluster(t, 3, 0)
	l := c.leader(t)
	base := "http://" + c.addrs[l]

	// Node-to-node endpoints demand the cluster secret.
	for name, hdr := range map[string]map[string]string{"missing": nil, "wrong": {"X-Cluster-Secret": "nope"}} {
		if code, _ := rawDo(t, "POST", base+"/raft/vote", `{"term":99,"candidate":2}`, hdr); code != 403 {
			t.Errorf("%s secret: want 403, got %d", name, code)
		}
	}
	if code, _ := rawDo(t, "POST", base+"/raft/append", `{"term":99,"leader":2}`, nil); code != 403 {
		t.Error("an attacker must not be able to depose the leader with a forged AppendEntries")
	}
	if code, _ := rawDo(t, "POST", base+"/raft/vote", `not json`, map[string]string{"X-Cluster-Secret": secret}); code == 200 {
		t.Error("garbage must not be accepted")
	}
	if st := c.nodes[l].Status(); st.Role != "leader" || st.Term > 50 {
		t.Fatalf("forged RPCs changed the leader's state: %+v", st)
	}

	cases := []struct {
		name, method, path, body string
		hdr                      map[string]string
		want                     int
	}{
		{"key too long", "PUT", "/kv/" + strings.Repeat("k", 600), "v", nil, 400},
		{"half a session", "PUT", "/kv/a", "v", map[string]string{"X-Client-Id": "x"}, 400},
		{"bad seq", "PUT", "/kv/a", "v", map[string]string{"X-Client-Id": "x", "X-Seq": "abc"}, 400},
		{"zero seq", "PUT", "/kv/a", "v", map[string]string{"X-Client-Id": "x", "X-Seq": "0"}, 400},
		{"value too large", "PUT", "/kv/big", strings.Repeat("x", 1<<20+10), nil, 400},
		{"cas needs json", "POST", "/cas/a", "plain text", nil, 400},
		{"bad delta", "POST", "/incr/a?delta=lots", "", nil, 400},
		{"healthz", "GET", "/healthz", "", nil, 200},
	}
	for _, tc := range cases {
		if code, body := rawDo(t, tc.method, base+tc.path, tc.body, tc.hdr); code != tc.want {
			t.Errorf("%s: want %d, got %d (%s)", tc.name, tc.want, code, strings.TrimSpace(body))
		}
	}
}

func TestHTTPFollowerRedirectsWithLeaderHeader(t *testing.T) {
	c := newHTTPCluster(t, 3, 0)
	l := c.leader(t)
	var follower uint64
	for _, id := range c.ids {
		if id != l {
			follower = id
		}
	}
	// Wait until the follower knows who leads, then ask it directly.
	deadline := time.Now().Add(5 * time.Second)
	for c.nodes[follower].Status().Leader != l {
		if time.Now().After(deadline) {
			t.Fatal("follower never learned the leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
	req, _ := http.NewRequest("PUT", "http://"+c.addrs[follower]+"/kv/x?y=1", strings.NewReader("v"))
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	loc := resp.Header.Get("Location")
	if resp.StatusCode != 307 || loc != "http://"+c.addrs[l]+"/kv/x?y=1" || resp.Header.Get("X-Raft-Leader") != fmt.Sprint(l) {
		t.Fatalf("want 307 to the leader, got %d %q (leader hdr %q)", resp.StatusCode, loc, resp.Header.Get("X-Raft-Leader"))
	}
}
