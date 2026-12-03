// Package client is a Go client for the raftkv cluster. It finds the leader,
// follows redirects, rides out elections and failovers by retrying, and makes
// every write exactly-once by sending a session (client id + sequence number)
// that stays the same across retries.
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

var ErrNotFound = errors.New("raftkv: key not found")

// ErrConflict is returned for requests the store rejected, e.g. INCR on a non-integer value.
type ErrConflict struct{ Message string }

func (e *ErrConflict) Error() string { return "raftkv: " + e.Message }

type Client struct {
	addrs []string
	hc    *http.Client
	id    string
	token string

	mu     sync.Mutex
	seq    uint64
	leader string
}

// New creates a client. addrs are any nodes of the cluster ("host:port"); one is enough, more is safer.
func New(addrs ...string) *Client {
	return NewWithToken("", addrs...)
}

// NewWithToken creates a client that authenticates with a bearer token.
func NewWithToken(token string, addrs ...string) *Client {
	cleanAddrs := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		if addr = strings.TrimSpace(addr); addr != "" {
			cleanAddrs = append(cleanAddrs, addr)
		}
	}
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return &Client{
		addrs: cleanAddrs, id: hex.EncodeToString(b), token: token,
		hc: &http.Client{
			Timeout:       10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (c *Client) nextSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	return c.seq
}

func (c *Client) target(attempt int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader != "" {
		return c.leader
	}
	return c.addrs[attempt%len(c.addrs)]
}

func (c *Client) setLeader(addr string) {
	c.mu.Lock()
	c.leader = addr
	c.mu.Unlock()
}

type reply struct {
	status int
	body   []byte
}

// do sends one logical request, retrying until it gets a definitive answer or ctx ends.
// All attempts share the same seq, so the cluster applies a write at most once.
func (c *Client) do(ctx context.Context, method, path string, body []byte, seq uint64, extraHeaders map[string]string) (*reply, error) {
	if len(c.addrs) == 0 {
		return nil, errors.New("raftkv: no cluster addresses configured")
	}
	var lastErr error
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return nil, fmt.Errorf("%w (last error: %v)", err, lastErr)
			}
			return nil, err
		}
		addr := c.target(attempt)
		req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}
		if seq != 0 {
			req.Header.Set("X-Client-Id", c.id)
			req.Header.Set("X-Seq", strconv.FormatUint(seq, 10))
		}
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		resp, err := c.hc.Do(req)
		if err != nil { // node down or unreachable: try another
			lastErr = err
			c.setLeader("")
			sleep(ctx, backoff(attempt))
			continue
		}
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()

		switch {
		case resp.StatusCode == http.StatusTemporaryRedirect:
			if loc, err := url.Parse(resp.Header.Get("Location")); err == nil && loc.Host != "" {
				c.setLeader(loc.Host)
			}
			lastErr = errors.New("redirected to leader")
			if attempt > 0 {
				sleep(ctx, backoff(attempt/2))
			}
		case resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout:
			lastErr = fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(data)))
			c.setLeader("")
			sleep(ctx, backoff(attempt))
		default:
			return &reply{status: resp.StatusCode, body: data}, nil
		}
	}
}

func backoff(attempt int) time.Duration {
	d := 20 * time.Millisecond << uint(min(attempt, 5))
	return d
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

func errorFrom(r *reply) error {
	var e struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(r.body, &e)
	if e.Error == "" {
		e.Error = strings.TrimSpace(string(r.body))
	}
	if r.status == http.StatusConflict {
		return &ErrConflict{Message: e.Error}
	}
	return fmt.Errorf("raftkv: HTTP %d: %s", r.status, e.Error)
}

func kvPath(prefix, key string) string { return prefix + "/" + url.PathEscape(key) }

// Put stores value under key.
func (c *Client) Put(ctx context.Context, key, value string) error {
	r, err := c.do(ctx, http.MethodPut, kvPath("/kv", key), []byte(value), c.nextSeq(), nil)
	if err != nil {
		return err
	}
	if r.status != http.StatusNoContent {
		return errorFrom(r)
	}
	return nil
}

// Get is a linearizable read: it reflects every write that completed before it started.
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	r, err := c.do(ctx, http.MethodGet, kvPath("/kv", key), nil, 0, nil)
	if err != nil {
		return "", err
	}
	switch r.status {
	case http.StatusOK:
		return string(r.body), nil
	case http.StatusNotFound:
		return "", ErrNotFound
	}
	return "", errorFrom(r)
}

// GetStale reads from the node at addr without consulting the leader: fast, but possibly out of date.
func (c *Client) GetStale(ctx context.Context, addr, key string) (string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+kvPath("/kv", key)+"?stale=1", nil)
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	switch resp.StatusCode {
	case http.StatusOK:
		return string(data), nil
	case http.StatusNotFound:
		return "", ErrNotFound
	}
	return "", errorFrom(&reply{status: resp.StatusCode, body: data})
}

// Delete removes key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	r, err := c.do(ctx, http.MethodDelete, kvPath("/kv", key), nil, c.nextSeq(), nil)
	if err != nil {
		return false, err
	}
	if r.status != http.StatusOK {
		return false, errorFrom(r)
	}
	var out struct {
		Existed bool `json:"existed"`
	}
	return out.Existed, json.Unmarshal(r.body, &out)
}

// CompareAndSwap sets key to value only if it currently equals *expect (or does not exist, when expect is nil).
func (c *Client) CompareAndSwap(ctx context.Context, key string, expect *string, value string) (bool, error) {
	body, _ := json.Marshal(map[string]any{"expect": expect, "value": value})
	r, err := c.do(ctx, http.MethodPost, kvPath("/cas", key), body, c.nextSeq(), map[string]string{"Content-Type": "application/json"})
	if err != nil {
		return false, err
	}
	if r.status != http.StatusOK {
		return false, errorFrom(r)
	}
	var out struct {
		Swapped bool `json:"swapped"`
	}
	return out.Swapped, json.Unmarshal(r.body, &out)
}

// Incr atomically adds delta to the integer at key (a missing key counts as 0) and returns the result.
func (c *Client) Incr(ctx context.Context, key string, delta int64) (int64, error) {
	r, err := c.do(ctx, http.MethodPost, kvPath("/incr", key)+"?delta="+strconv.FormatInt(delta, 10), nil, c.nextSeq(), nil)
	if err != nil {
		return 0, err
	}
	if r.status != http.StatusOK {
		return 0, errorFrom(r)
	}
	var out struct {
		Value int64 `json:"value"`
	}
	return out.Value, json.Unmarshal(r.body, &out)
}

// NodeStatus describes one node as it sees itself.
type NodeStatus struct {
	Addr          string `json:"-"`
	ID            uint64 `json:"id"`
	Role          string `json:"role"`
	Term          uint64 `json:"term"`
	Leader        uint64 `json:"leader"`
	CommitIndex   uint64 `json:"commit_index"`
	Applied       uint64 `json:"applied"`
	LastIndex     uint64 `json:"last_index"`
	SnapshotIndex uint64 `json:"snapshot_index"`
	LogEntries    int    `json:"log_entries"`
}

// Status asks the node at addr about itself.
func (c *Client) Status(ctx context.Context, addr string) (*NodeStatus, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/status", nil)
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out struct {
		Node NodeStatus `json:"node"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	out.Node.Addr = addr
	return &out.Node, nil
}
