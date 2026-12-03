package kv

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/devnabibia/Raft/internal/raft"
)

func apply(t *testing.T, s *Store, idx uint64, c Command) Result {
	t.Helper()
	b, _ := json.Marshal(c)
	return s.Apply(raft.Entry{Index: idx, Term: 1, Type: raft.EntryNormal, Data: b}).(Result)
}

func sp(s string) *string { return &s }

func TestPutGetDelete(t *testing.T) {
	s := NewStore()
	apply(t, s, 1, Command{Op: OpPut, Key: "a", Value: "1"})
	if v, ok := s.Get("a"); !ok || v != "1" {
		t.Fatal("put/get")
	}
	if r := apply(t, s, 2, Command{Op: OpDelete, Key: "a"}); !r.Found {
		t.Fatal("delete of an existing key must report it existed")
	}
	if r := apply(t, s, 3, Command{Op: OpDelete, Key: "a"}); r.Found {
		t.Fatal("second delete")
	}
}

func TestCAS(t *testing.T) {
	s := NewStore()
	if r := apply(t, s, 1, Command{Op: OpCAS, Key: "k", Value: "v1"}); !r.Swapped { // expect nil: create if absent
		t.Fatal("create-if-absent")
	}
	if r := apply(t, s, 2, Command{Op: OpCAS, Key: "k", Value: "v2"}); r.Swapped {
		t.Fatal("create-if-absent on an existing key must fail")
	}
	if r := apply(t, s, 3, Command{Op: OpCAS, Key: "k", Expect: sp("wrong"), Value: "v2"}); r.Swapped {
		t.Fatal("wrong expectation")
	}
	if r := apply(t, s, 4, Command{Op: OpCAS, Key: "k", Expect: sp("v1"), Value: "v2"}); !r.Swapped {
		t.Fatal("right expectation")
	}
	if r := apply(t, s, 5, Command{Op: OpCAS, Key: "nope", Expect: sp("x"), Value: "y"}); r.Swapped {
		t.Fatal("cas on a missing key with an expectation must fail")
	}
	if v, _ := s.Get("k"); v != "v2" {
		t.Fatal(v)
	}
}

func TestIncr(t *testing.T) {
	s := NewStore()
	if r := apply(t, s, 1, Command{Op: OpIncr, Key: "n", Delta: 5}); r.N != 5 {
		t.Fatal(r)
	}
	if r := apply(t, s, 2, Command{Op: OpIncr, Key: "n", Delta: -7}); r.N != -2 {
		t.Fatal(r)
	}
	apply(t, s, 3, Command{Op: OpPut, Key: "s", Value: "text"})
	if r := apply(t, s, 4, Command{Op: OpIncr, Key: "s", Delta: 1}); r.Err == "" {
		t.Fatal("incr on a non-integer must be an error")
	}
	apply(t, s, 5, Command{Op: OpPut, Key: "max", Value: fmt.Sprint(math.MaxInt64)})
	if r := apply(t, s, 6, Command{Op: OpIncr, Key: "max", Delta: 1}); r.Err == "" {
		t.Fatal("overflow must be detected, not wrapped")
	}
	if v, _ := s.Get("max"); v != fmt.Sprint(math.MaxInt64) {
		t.Fatal("a failed incr must not change the value")
	}
}

func TestSessionsMakeRetriesIdempotent(t *testing.T) {
	s := NewStore()
	inc := func(idx, seq uint64) Result {
		return apply(t, s, idx, Command{Op: OpIncr, Key: "n", Delta: 1, ClientID: "c", Seq: seq})
	}
	if r := inc(1, 1); r.N != 1 {
		t.Fatal(r)
	}
	if r := inc(2, 1); r.N != 1 { // the same request again (a retry): must NOT increment, must replay the answer
		t.Fatalf("retry applied twice: %+v", r)
	}
	if r := inc(3, 2); r.N != 2 {
		t.Fatal(r)
	}
	if r := inc(4, 1); r.Err == "" { // an old request resurfacing after a newer one
		t.Fatalf("stale sequence number must be refused: %+v", r)
	}
	if v, _ := s.Get("n"); v != "2" {
		t.Fatalf("n=%s", v)
	}
	// Two different clients do not interfere.
	if r := apply(t, s, 5, Command{Op: OpIncr, Key: "n", Delta: 1, ClientID: "other", Seq: 1}); r.N != 3 {
		t.Fatal(r)
	}
}

func TestMalformedCommandIsDeterministicallyRejected(t *testing.T) {
	s := NewStore()
	r := s.Apply(raft.Entry{Index: 1, Term: 1, Data: []byte("{not json")}).(Result)
	if r.Err == "" || s.Len() != 0 {
		t.Fatal("garbage in the log must be a no-op error, not a crash")
	}
	if r := apply(t, s, 2, Command{Op: "explode", Key: "k"}); r.Err == "" {
		t.Fatal("unknown op")
	}
}

func TestSnapshotRestoreRoundTripIncludingSessions(t *testing.T) {
	s := NewStore()
	apply(t, s, 1, Command{Op: OpPut, Key: "a", Value: "1", ClientID: "c", Seq: 1})
	apply(t, s, 2, Command{Op: OpIncr, Key: "n", Delta: 4, ClientID: "c", Seq: 2})
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	r := NewStore()
	if err := r.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(s.Dump(), r.Dump()) {
		t.Fatal("data differs after restore")
	}
	// The dedup table survives too: a retry that arrives after a restore is still recognised.
	if res := apply(t, r, 3, Command{Op: OpIncr, Key: "n", Delta: 4, ClientID: "c", Seq: 2}); res.N != 4 {
		t.Fatalf("session lost in snapshot: %+v", res)
	}
	if err := r.Restore([]byte("{broken")); err == nil {
		t.Fatal("corrupt snapshot must be rejected")
	}
	if err := r.Restore(nil); err != nil || r.Len() != 0 {
		t.Fatal("an empty snapshot means an empty store")
	}
}

func TestSessionEvictionIsDeterministic(t *testing.T) {
	// Every replica must evict the SAME sessions, or their states would diverge.
	build := func() *Store {
		s := NewStore()
		s.maxSessions = 5
		for i := 0; i < 12; i++ {
			apply(t, s, uint64(i+1), Command{Op: OpIncr, Key: "n", Delta: 1, ClientID: fmt.Sprintf("client-%02d", i), Seq: 1})
		}
		return s
	}
	a, b := build(), build()
	if len(a.sessions) != 5 || !reflect.DeepEqual(a.sessions, b.sessions) {
		t.Fatalf("eviction differs between replicas: %d vs %d sessions", len(a.sessions), len(b.sessions))
	}
	if _, ok := a.sessions["client-11"]; !ok {
		t.Fatal("the most recent session must be kept")
	}
	if _, ok := a.sessions["client-00"]; ok {
		t.Fatal("the oldest session must be evicted first")
	}
}

func TestTwoReplicasApplyingTheSameLogAgree(t *testing.T) {
	cmds := []Command{
		{Op: OpPut, Key: "a", Value: "1"}, {Op: OpCAS, Key: "a", Expect: sp("1"), Value: "2"},
		{Op: OpIncr, Key: "n", Delta: 3, ClientID: "x", Seq: 1}, {Op: OpIncr, Key: "n", Delta: 3, ClientID: "x", Seq: 1},
		{Op: OpDelete, Key: "a"}, {Op: OpPut, Key: "b", Value: "z"}, {Op: OpIncr, Key: "b", Delta: 1},
	}
	r1, r2 := NewStore(), NewStore()
	for i, c := range cmds {
		a, b := apply(t, r1, uint64(i+1), c), apply(t, r2, uint64(i+1), c)
		if a != b {
			t.Fatalf("command %d returned different results on two replicas: %+v vs %+v", i, a, b)
		}
	}
	if !reflect.DeepEqual(r1.Dump(), r2.Dump()) {
		t.Fatal("replicas diverged")
	}
}
