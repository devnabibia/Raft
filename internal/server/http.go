package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/devnabibia/Raft/internal/raft"
)

const (
	maxKeyLen   = 512
	maxValueLen = 1 << 20
)

// API is the client-facing HTTP interface of one node.
//
//	PUT    /kv/{key}            body = value           -> 204
//	GET    /kv/{key}[?stale=1]                          -> 200 value | 404
//	DELETE /kv/{key}                                    -> 200 {"existed":bool}
//	POST   /cas/{key}           {"expect":"x"|null,"value":"y"}  -> 200 {"swapped":bool}
//	POST   /incr/{key}[?delta=N]                        -> 200 {"value":N}
//	GET    /status                                      -> node and cluster state
//
// Writes may carry X-Client-Id and X-Seq so a retried request is applied exactly once.
// A node that is not the leader answers 307 with the leader's address when it knows it.
type API struct {
	Node    *Node
	Peers   map[uint64]string // node id -> host:port, used to build redirects
	Timeout time.Duration
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /kv/{key...}", a.put)
	mux.HandleFunc("GET /kv/{key...}", a.get)
	mux.HandleFunc("DELETE /kv/{key...}", a.del)
	mux.HandleFunc("POST /cas/{key...}", a.cas)
	mux.HandleFunc("POST /incr/{key...}", a.incr)
	mux.HandleFunc("GET /status", a.status)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") })
	return mux
}

func (a *API) ctx(r *http.Request) (context.Context, context.CancelFunc) {
	t := a.Timeout
	if t == 0 {
		t = 5 * time.Second
	}
	return context.WithTimeout(r.Context(), t)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (a *API) fail(w http.ResponseWriter, r *http.Request, err error) {
	var nl *raft.NotLeaderError
	switch {
	case errors.As(err, &nl):
		if addr, ok := a.Peers[nl.Leader]; ok && nl.Leader != a.Node.ID() {
			w.Header().Set("X-Raft-Leader", strconv.FormatUint(nl.Leader, 10))
			http.Redirect(w, r, "http://"+addr+r.URL.RequestURI(), http.StatusTemporaryRedirect)
			return
		}
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "no leader known right now, retry shortly"})
	case errors.Is(err, ErrBadRequest):
		writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error()})
	case errors.Is(err, raft.ErrLeadershipLost):
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "leadership changed while the request was in flight: it may or may not have been applied. Retry with the same X-Client-Id and X-Seq to apply it exactly once"})
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		writeJSON(w, http.StatusGatewayTimeout, map[string]any{"error": "timed out (no majority reachable?). The write may or may not have been applied"})
	case errors.Is(err, raft.ErrStopped):
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "node is shutting down"})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
	}
}

func session(r *http.Request) (Session, error) {
	id, seq := r.Header.Get("X-Client-Id"), r.Header.Get("X-Seq")
	if id == "" && seq == "" {
		return Session{}, nil
	}
	n, err := strconv.ParseUint(seq, 10, 64)
	if id == "" || err != nil || len(id) > 128 || n == 0 {
		return Session{}, fmt.Errorf("%w: X-Client-Id and a positive integer X-Seq must be sent together", ErrBadRequest)
	}
	return Session{ClientID: id, Seq: n}, nil
}

func badRequest(w http.ResponseWriter, msg string) {
	writeJSON(w, http.StatusBadRequest, map[string]any{"error": msg})
}

func key(w http.ResponseWriter, r *http.Request) (string, bool) {
	k := r.PathValue("key")
	if k == "" || len(k) > maxKeyLen {
		badRequest(w, "key must be 1 to 512 bytes")
		return "", false
	}
	return k, true
}

func (a *API) put(w http.ResponseWriter, r *http.Request) {
	k, ok := key(w, r)
	if !ok {
		return
	}
	s, err := session(r)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	val, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueLen))
	if err != nil {
		badRequest(w, "value too large (max 1 MiB) or unreadable")
		return
	}
	ctx, cancel := a.ctx(r)
	defer cancel()
	if err := a.Node.Put(ctx, k, string(val), s); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	k, ok := key(w, r)
	if !ok {
		return
	}
	mode := Linearizable
	if r.URL.Query().Get("stale") == "1" {
		mode = Stale
	}
	ctx, cancel := a.ctx(r)
	defer cancel()
	v, found, err := a.Node.Get(ctx, k, mode)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !found {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "key not found"})
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	io.WriteString(w, v)
}

func (a *API) del(w http.ResponseWriter, r *http.Request) {
	k, ok := key(w, r)
	if !ok {
		return
	}
	s, err := session(r)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	ctx, cancel := a.ctx(r)
	defer cancel()
	existed, err := a.Node.Delete(ctx, k, s)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"existed": existed})
}

func (a *API) cas(w http.ResponseWriter, r *http.Request) {
	k, ok := key(w, r)
	if !ok {
		return
	}
	s, err := session(r)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	var body struct {
		Expect *string `json:"expect"`
		Value  string  `json:"value"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxValueLen+4096)).Decode(&body); err != nil {
		badRequest(w, `body must be JSON like {"expect":"old","value":"new"} (expect null = key must not exist)`)
		return
	}
	ctx, cancel := a.ctx(r)
	defer cancel()
	swapped, err := a.Node.CAS(ctx, k, body.Expect, body.Value, s)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"swapped": swapped})
}

func (a *API) incr(w http.ResponseWriter, r *http.Request) {
	k, ok := key(w, r)
	if !ok {
		return
	}
	s, err := session(r)
	if err != nil {
		badRequest(w, err.Error())
		return
	}
	delta := int64(1)
	if d := r.URL.Query().Get("delta"); d != "" {
		if delta, err = strconv.ParseInt(d, 10, 64); err != nil {
			badRequest(w, "delta must be an integer")
			return
		}
	}
	ctx, cancel := a.ctx(r)
	defer cancel()
	n, err := a.Node.Incr(ctx, k, delta, s)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"value": n})
}

func (a *API) status(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"node": a.Node.Status(), "keys": a.Node.Store().Len(), "peers": a.Peers})
}
