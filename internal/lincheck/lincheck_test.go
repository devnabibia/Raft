package lincheck

import "testing"

func sp(s string) *string { return &s }

func put(c int, key, v string, s, e int64) Op {
	return Op{Client: c, Key: key, Kind: Put, Value: v, Done: true, Start: s, End: e}
}
func get(c int, key string, found bool, out string, s, e int64) Op {
	return Op{Client: c, Key: key, Kind: Get, Found: found, Out: out, Done: true, Start: s, End: e}
}

func TestAcceptsLinearizableHistories(t *testing.T) {
	good := map[string][]Op{
		"sequential":         {put(1, "x", "1", 0, 1), get(1, "x", true, "1", 2, 3), put(1, "x", "2", 4, 5), get(1, "x", true, "2", 6, 7)},
		"read of absent key": {get(1, "x", false, "", 0, 1)},
		"concurrent write and read may see either value": {
			put(1, "x", "1", 0, 10), get(2, "x", true, "1", 2, 3), get(3, "x", false, "", 1, 2)},
		"read overlapping a write sees the new value": {put(1, "x", "1", 0, 10), get(2, "x", true, "1", 4, 5), get(2, "x", true, "1", 6, 7)},
		"unfinished write that took effect": {
			{Client: 1, Key: "x", Kind: Put, Value: "1", Start: 0}, // never returned
			get(2, "x", true, "1", 5, 6)},
		"unfinished write that did not take effect": {
			{Client: 1, Key: "x", Kind: Put, Value: "1", Start: 0},
			get(2, "x", false, "", 5, 6), get(2, "x", false, "", 7, 8)},
		"cas success then failure": {
			put(1, "x", "a", 0, 1),
			{Client: 1, Key: "x", Kind: CAS, Expect: sp("a"), Value: "b", Done: true, Swapped: true, Start: 2, End: 3},
			{Client: 2, Key: "x", Kind: CAS, Expect: sp("a"), Value: "c", Done: true, Swapped: false, Start: 4, End: 5},
			get(1, "x", true, "b", 6, 7)},
		"create-if-absent": {
			{Client: 1, Key: "x", Kind: CAS, Value: "1", Done: true, Swapped: true, Start: 0, End: 1},
			{Client: 2, Key: "x", Kind: CAS, Value: "2", Done: true, Swapped: false, Start: 2, End: 3}},
		"delete":               {put(1, "x", "1", 0, 1), {Client: 1, Key: "x", Kind: Delete, Done: true, Found: true, Start: 2, End: 3}, get(1, "x", false, "", 4, 5)},
		"keys are independent": {put(1, "x", "1", 0, 1), get(2, "y", false, "", 5, 6)},
	}
	for name, h := range good {
		if r := Check(h); !r.OK {
			t.Errorf("%s should be linearizable:\n%s", name, r.Message)
		}
	}
}

func TestRejectsNonLinearizableHistories(t *testing.T) {
	bad := map[string][]Op{
		"stale read after a later write completed": {
			put(1, "x", "1", 0, 1), put(1, "x", "2", 2, 3), get(2, "x", true, "1", 4, 5)},
		"read of a value that was never written": {put(1, "x", "1", 0, 1), get(2, "x", true, "ghost", 2, 3)},
		"absent after a write completed":         {put(1, "x", "1", 0, 1), get(2, "x", false, "", 2, 3)},
		"time travel: value flips back": {
			put(1, "x", "1", 0, 1), put(2, "x", "2", 2, 3),
			get(3, "x", true, "2", 4, 5), get(3, "x", true, "1", 6, 7)},
		"two clients both win the same cas": {
			put(1, "x", "a", 0, 1),
			{Client: 1, Key: "x", Kind: CAS, Expect: sp("a"), Value: "b", Done: true, Swapped: true, Start: 2, End: 5},
			{Client: 2, Key: "x", Kind: CAS, Expect: sp("a"), Value: "c", Done: true, Swapped: true, Start: 3, End: 6}},
		"read after delete still sees the value": {
			put(1, "x", "1", 0, 1), {Client: 1, Key: "x", Kind: Delete, Done: true, Found: true, Start: 2, End: 3}, get(2, "x", true, "1", 4, 5)},
		"delete claims the key existed when it did not": {{Client: 1, Key: "x", Kind: Delete, Done: true, Found: true, Start: 0, End: 1}},
		"unfinished write cannot explain a read that happened before it began": {
			get(1, "x", true, "1", 0, 1), {Client: 2, Key: "x", Kind: Put, Value: "1", Start: 5}},
	}
	for name, h := range bad {
		if r := Check(h); r.OK {
			t.Errorf("%s must be rejected", name)
		}
	}
}

func TestReportsOffendingKeyAndHistory(t *testing.T) {
	r := Check([]Op{put(1, "ok", "1", 0, 1), put(1, "bad", "1", 0, 1), get(2, "bad", false, "", 2, 3)})
	if r.OK || r.Key != "bad" || r.Message == "" {
		t.Fatalf("%+v", r)
	}
}

func TestHandlesRealisticConcurrencyQuickly(t *testing.T) {
	// 8 clients writing at the same moment, then reads of one of the written values.
	var ops []Op
	for i := 0; i < 8; i++ {
		ops = append(ops, put(i, "x", string(rune('a'+i)), 0, 100))
	}
	ops = append(ops, get(99, "x", true, "c", 101, 102), get(99, "x", true, "c", 103, 104))
	if r := Check(ops); !r.OK {
		t.Fatalf("%s", r.Message)
	}
	ops = append(ops, get(99, "x", true, "a", 105, 106)) // the value cannot change back without a write
	if r := Check(ops); r.OK || r.Inconclusive {
		t.Fatalf("must be rejected quickly, got %+v", r)
	}
}

func TestPathologicalHistoryEndsInconclusiveInsteadOfHanging(t *testing.T) {
	var ops []Op
	for i := 0; i < 40; i++ {
		ops = append(ops, put(i, "x", string(rune('A'+i%26))+string(rune('0'+i/26)), 0, 100))
	}
	ops = append(ops, get(99, "x", true, "nope", 101, 102)) // unsatisfiable, forces full exploration
	r := Check(ops)
	if r.OK || !r.Inconclusive {
		t.Fatalf("expected an inconclusive result, got %+v", r)
	}
}
