package raft

// Storage persists the parts of Raft state that must survive a crash. Every
// method must be durable (fsynced) before it returns: Raft's safety depends on
// a node never forgetting a vote it cast or an entry it acknowledged.
type Storage interface {
	Load() (Loaded, error)
	SaveHardState(hs HardState) error
	// AppendEntries first removes every stored entry with index >= truncateFrom (when
	// truncateFrom > 0), then appends entries, all as one durable step.
	AppendEntries(truncateFrom uint64, entries []Entry) error
	// SaveSnapshot durably stores s and discards the log prefix it replaces. remaining
	// are the log entries that follow s.Index and must be kept.
	SaveSnapshot(s Snapshot, remaining []Entry) error
	Close() error
}

type Loaded struct {
	HardState HardState
	Snapshot  *Snapshot
	Entries   []Entry
}

// reconcile makes the stored log consistent with the stored snapshot. A crash
// between "snapshot written" and "log compacted" leaves entries the snapshot
// already covers; an InstallSnapshot may also have replaced a conflicting log.
func reconcile(snap Snapshot, entries []Entry) []Entry {
	if snap.Index == 0 {
		return entries
	}
	var atSnap *Entry
	kept := make([]Entry, 0, len(entries))
	for i := range entries {
		switch {
		case entries[i].Index == snap.Index:
			atSnap = &entries[i]
		case entries[i].Index > snap.Index:
			kept = append(kept, entries[i])
		}
	}
	if atSnap != nil && atSnap.Term != snap.Term {
		return nil // our log disagrees with the (committed) snapshot: it is garbage
	}
	if len(kept) > 0 && kept[0].Index != snap.Index+1 {
		return nil
	}
	return kept
}
