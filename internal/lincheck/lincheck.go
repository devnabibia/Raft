// Package lincheck decides whether a recorded history of key-value operations is
// linearizable: whether some total order of the operations exists that respects
// real time (an operation that finished before another began comes first) and in
// which every operation returned what a plain, single-copy map would return.
//
// This is the correctness criterion for a replicated store, so it is what the
// chaos tests assert. The search is the Wing & Gong algorithm with memoisation.
// Operations whose outcome the client never learned (it timed out during a
// crash, say) may or may not have taken effect, and may take effect at any
// moment after they started: the checker accounts for both possibilities.
package lincheck

import (
	"fmt"
	"sort"
	"strings"
)

type Kind int

const (
	Put Kind = iota
	Get
	CAS
	Delete
)

func (k Kind) String() string { return [...]string{"put", "get", "cas", "delete"}[k] }

type Op struct {
	ID     int
	Client int
	Key    string
	Kind   Kind
	Value  string  // Put: value written. CAS: new value.
	Expect *string // CAS precondition; nil means "key must not exist"

	Done       bool // false: the client never learned the outcome
	Found      bool // Get/Delete: the key existed
	Out        string
	Swapped    bool  // CAS
	Start, End int64 // invoke / return times (End is ignored when !Done)
}

func (o Op) String() string {
	span := fmt.Sprintf("[%d..%d]", o.Start, o.End)
	if !o.Done {
		span = fmt.Sprintf("[%d..?]", o.Start)
	}
	var s string
	switch o.Kind {
	case Put:
		s = fmt.Sprintf("put(%s=%q)", o.Key, o.Value)
	case Get:
		if !o.Done {
			s = fmt.Sprintf("get(%s)->?", o.Key)
		} else if o.Found {
			s = fmt.Sprintf("get(%s)->%q", o.Key, o.Out)
		} else {
			s = fmt.Sprintf("get(%s)->absent", o.Key)
		}
	case Delete:
		s = fmt.Sprintf("delete(%s)", o.Key)
		if o.Done {
			s += fmt.Sprintf("->existed=%v", o.Found)
		}
	case CAS:
		exp := "absent"
		if o.Expect != nil {
			exp = fmt.Sprintf("%q", *o.Expect)
		}
		s = fmt.Sprintf("cas(%s: %s->%q)", o.Key, exp, o.Value)
		if o.Done {
			s += fmt.Sprintf("->swapped=%v", o.Swapped)
		}
	}
	return fmt.Sprintf("c%d %s %s", o.Client, span, s)
}

type Result struct {
	OK bool
	// Inconclusive means the search gave up (history too concurrent to decide within the
	// budget). It is neither a pass nor proof of a bug, and callers should treat it as a failure to verify.
	Inconclusive bool
	Key          string // the key whose history is not linearizable
	Message      string
}

// searchBudget bounds the number of distinct states explored per key. The problem is
// NP-complete in general; realistic histories (a few concurrent clients) need far fewer.
const searchBudget = 600_000

const maxOpsPerKey = 62

// Check verifies each key's history independently (operations on different keys cannot
// interact in a key-value store).
func Check(ops []Op) Result {
	byKey := map[string][]Op{}
	for _, o := range ops {
		if o.Kind == Get && !o.Done {
			continue // an unfinished read changed nothing
		}
		byKey[o.Key] = append(byKey[o.Key], o)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		hist := byKey[k]
		if len(hist) > maxOpsPerKey {
			return Result{Key: k, Message: fmt.Sprintf("history for %q has %d operations; the checker supports at most %d", k, len(hist), maxOpsPerKey)}
		}
		ok, exhausted := checkKey(hist)
		if exhausted {
			return Result{Inconclusive: true, Key: k, Message: fmt.Sprintf("checking key %q exceeded the search budget (%d operations, too many overlapping): result unknown", k, len(hist))}
		}
		if !ok {
			sort.Slice(hist, func(i, j int) bool { return hist[i].Start < hist[j].Start })
			var b strings.Builder
			fmt.Fprintf(&b, "history of key %q is NOT linearizable:\n", k)
			for _, o := range hist {
				fmt.Fprintf(&b, "  %s\n", o)
			}
			return Result{Key: k, Message: b.String()}
		}
	}
	return Result{OK: true}
}

type state struct {
	exists bool
	val    string
}

// apply runs op against st. For a finished op it also checks the recorded result.
func apply(o Op, st state) (state, bool) {
	switch o.Kind {
	case Put:
		return state{true, o.Value}, true
	case Delete:
		if o.Done && o.Found != st.exists {
			return st, false
		}
		return state{}, true
	case Get:
		if o.Found != st.exists || (o.Found && o.Out != st.val) {
			return st, false
		}
		return st, true
	case CAS:
		cond := (o.Expect == nil && !st.exists) || (o.Expect != nil && st.exists && st.val == *o.Expect)
		if o.Done && o.Swapped != cond {
			return st, false
		}
		if cond {
			return state{true, o.Value}, true
		}
		return st, true
	}
	return st, false
}

func checkKey(ops []Op) (ok, exhausted bool) {
	n := len(ops)
	var completeMask uint64
	for i, o := range ops {
		if o.Done {
			completeMask |= 1 << uint(i)
		}
	}
	type memo struct {
		mask uint64
		st   state
	}
	failed := map[memo]bool{}
	budgetLeft := searchBudget

	var dfs func(mask uint64, st state) bool
	dfs = func(mask uint64, st state) bool {
		if mask&completeMask == completeMask {
			return true // every finished operation is placed; unfinished ones may simply not have happened
		}
		m := memo{mask, st}
		if failed[m] {
			return false
		}
		if budgetLeft--; budgetLeft < 0 {
			return false
		}
		for i := 0; i < n; i++ {
			if mask&(1<<uint(i)) != 0 {
				continue
			}
			// i may come next only if no still-unplaced finished operation ended before i began.
			minimal := true
			for j := 0; j < n; j++ {
				if j != i && mask&(1<<uint(j)) == 0 && ops[j].Done && ops[j].End < ops[i].Start {
					minimal = false
					break
				}
			}
			if !minimal {
				continue
			}
			if next, ok := apply(ops[i], st); ok && dfs(mask|1<<uint(i), next) {
				return true
			}
		}
		failed[m] = true
		return false
	}
	ok = dfs(0, state{})
	return ok, !ok && budgetLeft < 0
}
