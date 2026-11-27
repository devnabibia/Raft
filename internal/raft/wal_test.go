package raft

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func mkEntries(from uint64, terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Index: from + uint64(i), Term: t, Type: EntryNormal, Data: []byte{byte(from) + byte(i)}}
	}
	return out
}

func openLoad(t *testing.T, dir string) (*WAL, Loaded) {
	t.Helper()
	w, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	l, err := w.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	return w, l
}

func termsOf(es []Entry) []uint64 {
	var out []uint64
	for _, e := range es {
		out = append(out, e.Term)
	}
	return out
}

func TestWALRoundTripWithTruncation(t *testing.T) {
	dir := t.TempDir()
	w, l := openLoad(t, dir)
	if l.HardState != (HardState{}) || len(l.Entries) != 0 || l.Snapshot != nil {
		t.Fatalf("fresh WAL should be empty: %+v", l)
	}
	must(t, w.SaveHardState(HardState{Term: 3, VotedFor: 2}))
	must(t, w.AppendEntries(0, mkEntries(1, 1, 1, 1, 2, 2)))
	must(t, w.AppendEntries(4, mkEntries(4, 3, 3, 3))) // overwrite 4,5 and extend to 6
	must(t, w.SaveHardState(HardState{Term: 4, VotedFor: 0}))
	w.Close()

	_, l = openLoad(t, dir)
	if l.HardState != (HardState{Term: 4}) {
		t.Fatalf("hard state %+v", l.HardState)
	}
	if !reflect.DeepEqual(termsOf(l.Entries), []uint64{1, 1, 1, 3, 3, 3}) || l.Entries[5].Index != 6 {
		t.Fatalf("entries %+v", l.Entries)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestWALTornTailAtEveryPossibleCutPoint(t *testing.T) {
	// Simulate a crash at EVERY byte offset inside the final record: it must always be dropped cleanly.
	base := t.TempDir()
	w, _ := openLoad(t, base)
	must(t, w.AppendEntries(0, mkEntries(1, 1, 1)))
	w.Close()
	good, _ := os.ReadFile(filepath.Join(base, walName))
	last := entryRecord(Entry{Index: 3, Term: 1, Type: EntryNormal, Data: []byte("last-record")})

	for cut := 1; cut < len(last); cut++ {
		dir := t.TempDir()
		os.WriteFile(filepath.Join(dir, walName), append(append([]byte(nil), good...), last[:cut]...), 0o600)
		w, l := openLoad(t, dir)
		if len(l.Entries) != 2 {
			t.Fatalf("cut at %d: want 2 entries, got %d", cut, len(l.Entries))
		}
		must(t, w.AppendEntries(0, mkEntries(3, 1))) // appending after repair must produce a valid log
		w.Close()
		_, l = openLoad(t, dir)
		if len(l.Entries) != 3 {
			t.Fatalf("cut at %d: write after repair was lost (%d entries)", cut, len(l.Entries))
		}
	}
}

func TestWALCorruptionHandling(t *testing.T) {
	dir := t.TempDir()
	w, _ := openLoad(t, dir)
	must(t, w.AppendEntries(0, mkEntries(1, 1, 1, 1)))
	w.Close()
	path := filepath.Join(dir, walName)
	orig, _ := os.ReadFile(path)

	// Damage in the middle, with valid records after it: must refuse rather than silently lose data.
	mid := append([]byte(nil), orig...)
	mid[12] ^= 0xFF
	os.WriteFile(path, mid, 0o600)
	w2, _ := OpenWAL(dir)
	if _, err := w2.Load(); err == nil {
		t.Fatal("mid-file corruption must be reported, not skipped")
	}

	// A bad checksum on the very last record is indistinguishable from a torn write: dropped.
	tail := append([]byte(nil), orig...)
	tail[len(tail)-1] ^= 0xFF
	os.WriteFile(path, tail, 0o600)
	_, l := openLoad(t, dir)
	if len(l.Entries) != 2 {
		t.Fatalf("want the 2 intact entries, got %d", len(l.Entries))
	}
}

func TestWALSnapshotCompaction(t *testing.T) {
	dir := t.TempDir()
	w, _ := openLoad(t, dir)
	must(t, w.SaveHardState(HardState{Term: 7, VotedFor: 3}))
	ents := mkEntries(1, 1, 1, 2, 2, 3, 3, 3, 4, 4, 4)
	must(t, w.AppendEntries(0, ents))
	sizeBefore := fileSize(t, filepath.Join(dir, walName))

	must(t, w.SaveSnapshot(Snapshot{Index: 5, Term: 3, Data: []byte("state-at-5")}, ents[5:]))
	if fileSize(t, filepath.Join(dir, walName)) >= sizeBefore {
		t.Fatal("log did not shrink after compaction")
	}
	must(t, w.AppendEntries(0, mkEntries(11, 4))) // the log keeps working after compaction
	w.Close()

	_, l := openLoad(t, dir)
	if l.Snapshot == nil || l.Snapshot.Index != 5 || l.Snapshot.Term != 3 || string(l.Snapshot.Data) != "state-at-5" {
		t.Fatalf("snapshot %+v", l.Snapshot)
	}
	if l.HardState != (HardState{Term: 7, VotedFor: 3}) {
		t.Fatalf("hard state lost by compaction: %+v", l.HardState)
	}
	if len(l.Entries) != 6 || l.Entries[0].Index != 6 || l.Entries[5].Index != 11 {
		t.Fatalf("entries %+v", l.Entries)
	}
}

func fileSize(t *testing.T, p string) int64 {
	st, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

func TestWALCrashBetweenSnapshotAndLogCompaction(t *testing.T) {
	dir := t.TempDir()
	w, _ := openLoad(t, dir)
	ents := mkEntries(1, 1, 1, 2, 2, 3, 3, 3)
	must(t, w.AppendEntries(0, ents))
	oldLog, _ := os.ReadFile(filepath.Join(dir, walName))
	must(t, w.SaveSnapshot(Snapshot{Index: 4, Term: 2, Data: []byte("s")}, ents[4:]))
	w.Close()
	// The crash: the new snapshot reached disk but the log still has the old, uncompacted content.
	os.WriteFile(filepath.Join(dir, walName), oldLog, 0o600)

	_, l := openLoad(t, dir)
	if l.Snapshot == nil || l.Snapshot.Index != 4 || len(l.Entries) != 7 {
		t.Fatalf("raw load: %+v", l)
	}
	kept := reconcile(*l.Snapshot, l.Entries)
	if len(kept) != 3 || kept[0].Index != 5 {
		t.Fatalf("reconcile should drop entries the snapshot covers, got %+v", kept)
	}
}

func TestReconcileRules(t *testing.T) {
	snap := Snapshot{Index: 5, Term: 2}
	if got := reconcile(snap, mkEntries(1, 1, 1, 2, 2, 2, 3, 3)); len(got) != 2 || got[0].Index != 6 {
		t.Fatalf("matching log keeps its suffix: %+v", got)
	}
	if got := reconcile(snap, mkEntries(1, 1, 1, 2, 2, 9, 9, 9)); got != nil {
		t.Fatalf("log that disagrees with the committed snapshot must be discarded: %+v", got)
	}
	if got := reconcile(snap, mkEntries(1, 1, 1)); len(got) != 0 {
		t.Fatalf("snapshot ahead of the log: %+v", got)
	}
	if got := reconcile(Snapshot{}, mkEntries(1, 1, 1)); len(got) != 2 {
		t.Fatal("no snapshot: log untouched")
	}
}

func TestSnapshotFileCorruptionIsDetected(t *testing.T) {
	dir := t.TempDir()
	w, _ := openLoad(t, dir)
	must(t, w.SaveSnapshot(Snapshot{Index: 2, Term: 1, Data: []byte("payload")}, nil))
	w.Close()
	p := filepath.Join(dir, snapName)
	b, _ := os.ReadFile(p)
	b[len(b)-6] ^= 0xFF
	os.WriteFile(p, b, 0o600)
	w2, _ := OpenWAL(dir)
	if _, err := w2.Load(); err == nil {
		t.Fatal("a corrupted snapshot must never be loaded")
	}
}
