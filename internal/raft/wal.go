package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
)

// WAL is the on-disk Storage: an append-only write-ahead log of checksummed
// records plus a separate snapshot file.
//
//	wal.log       [len u32][crc32 u32][type u8][payload]...   (len covers type+payload)
//	snapshot.bin  "RSNP" index term datalen data crc32
//
// A record cut short by a crash (a "torn" final write) is detected by its length
// or checksum and dropped on startup. Damage anywhere else is reported, never
// silently skipped.
type WAL struct {
	mu     sync.Mutex
	dir    string
	f      *os.File
	hs     HardState
	closed bool
}

const (
	recHardState byte = 1
	recEntry     byte = 2
	recTruncate  byte = 3

	walName  = "wal.log"
	snapName = "snapshot.bin"
)

func OpenWAL(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &WAL{dir: dir}, nil
}

func encodeRecord(typ byte, payload []byte) []byte {
	buf := make([]byte, 9+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], uint32(1+len(payload)))
	buf[8] = typ
	copy(buf[9:], payload)
	binary.BigEndian.PutUint32(buf[4:8], crc32.ChecksumIEEE(buf[8:]))
	return buf
}

func hardStateRecord(hs HardState) []byte {
	p := make([]byte, 16)
	binary.BigEndian.PutUint64(p[0:], hs.Term)
	binary.BigEndian.PutUint64(p[8:], hs.VotedFor)
	return encodeRecord(recHardState, p)
}

func entryRecord(e Entry) []byte {
	p := make([]byte, 17+len(e.Data))
	binary.BigEndian.PutUint64(p[0:], e.Index)
	binary.BigEndian.PutUint64(p[8:], e.Term)
	p[16] = byte(e.Type)
	copy(p[17:], e.Data)
	return encodeRecord(recEntry, p)
}

func truncateRecord(from uint64) []byte {
	p := make([]byte, 8)
	binary.BigEndian.PutUint64(p, from)
	return encodeRecord(recTruncate, p)
}

// Load reads the snapshot and replays the log. It must be called once, before any write.
func (w *WAL) Load() (Loaded, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out Loaded

	snap, err := readSnapshotFile(filepath.Join(w.dir, snapName))
	if err != nil {
		return out, err
	}
	out.Snapshot = snap

	path := filepath.Join(w.dir, walName)
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return out, err
	}

	var entries []Entry
	off := 0
	for off < len(data) {
		if len(data)-off < 9 {
			slog.Warn("wal: dropping torn record header", "offset", off)
			break
		}
		n := int(binary.BigEndian.Uint32(data[off : off+4]))
		sum := binary.BigEndian.Uint32(data[off+4 : off+8])
		if n < 1 || off+8+n > len(data) {
			slog.Warn("wal: dropping torn final record", "offset", off)
			break
		}
		body := data[off+8 : off+8+n]
		if crc32.ChecksumIEEE(body) != sum {
			if off+8+n == len(data) {
				slog.Warn("wal: dropping final record with bad checksum", "offset", off)
				break
			}
			return out, fmt.Errorf("wal: corrupted record at byte %d (not at the tail): refusing to continue", off)
		}
		payload := body[1:]
		switch body[0] {
		case recHardState:
			if len(payload) != 16 {
				return out, fmt.Errorf("wal: bad hard-state record at byte %d", off)
			}
			out.HardState = HardState{Term: binary.BigEndian.Uint64(payload[0:]), VotedFor: binary.BigEndian.Uint64(payload[8:])}
		case recEntry:
			if len(payload) < 17 {
				return out, fmt.Errorf("wal: bad entry record at byte %d", off)
			}
			e := Entry{Index: binary.BigEndian.Uint64(payload[0:]), Term: binary.BigEndian.Uint64(payload[8:]), Type: EntryType(payload[16])}
			if len(payload) > 17 {
				e.Data = append([]byte(nil), payload[17:]...)
			}
			if len(entries) > 0 && e.Index != entries[len(entries)-1].Index+1 {
				return out, fmt.Errorf("wal: entry %d does not follow entry %d (log has a gap)", e.Index, entries[len(entries)-1].Index)
			}
			entries = append(entries, e)
		case recTruncate:
			if len(payload) != 8 {
				return out, fmt.Errorf("wal: bad truncate record at byte %d", off)
			}
			from := binary.BigEndian.Uint64(payload)
			cut := len(entries)
			for i, e := range entries {
				if e.Index >= from {
					cut = i
					break
				}
			}
			entries = entries[:cut]
		default:
			return out, fmt.Errorf("wal: unknown record type %d at byte %d", body[0], off)
		}
		off += 8 + n
	}
	if off < len(data) { // drop the torn tail so new records follow valid ones
		if err := os.Truncate(path, int64(off)); err != nil {
			return out, err
		}
	}

	out.Entries = entries
	w.hs = out.HardState
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return out, err
	}
	w.f = f
	return out, nil
}

func (w *WAL) write(buf []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.f == nil {
		return errors.New("wal: closed (or Load not called)")
	}
	if _, err := w.f.Write(buf); err != nil {
		return err
	}
	return w.f.Sync()
}

func (w *WAL) SaveHardState(hs HardState) error {
	if err := w.write(hardStateRecord(hs)); err != nil {
		return err
	}
	w.mu.Lock()
	w.hs = hs
	w.mu.Unlock()
	return nil
}

func (w *WAL) AppendEntries(truncateFrom uint64, entries []Entry) error {
	var buf bytes.Buffer
	if truncateFrom > 0 {
		buf.Write(truncateRecord(truncateFrom))
	}
	for _, e := range entries {
		buf.Write(entryRecord(e))
	}
	if buf.Len() == 0 {
		return nil
	}
	return w.write(buf.Bytes())
}

func (w *WAL) SaveSnapshot(s Snapshot, remaining []Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.f == nil {
		return errors.New("wal: closed (or Load not called)")
	}

	// 1. Write the snapshot file atomically.
	if err := writeSnapshotFile(filepath.Join(w.dir, snapName), s); err != nil {
		return err
	}

	// 2. Rewrite the log without the covered prefix. A crash between 1 and 2 is safe:
	//    on restart reconcile() drops the entries the snapshot already covers.
	var buf bytes.Buffer
	buf.Write(hardStateRecord(w.hs))
	for _, e := range remaining {
		buf.Write(entryRecord(e))
	}
	path := filepath.Join(w.dir, walName)
	tmp := path + ".tmp"
	if err := writeFileSync(tmp, buf.Bytes()); err != nil {
		return err
	}
	w.f.Close() // Windows cannot rename over an open file
	renameErr := os.Rename(tmp, path)
	nf, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		w.closed = true
		return fmt.Errorf("wal: reopen after compaction: %w", err)
	}
	w.f = nf
	if renameErr != nil {
		os.Remove(tmp)
		return renameErr // the old log is intact and still in use
	}
	syncDir(w.dir)
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.f == nil {
		w.closed = true
		return nil
	}
	w.closed = true
	err := w.f.Sync()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// ---------- snapshot file ----------

func writeSnapshotFile(path string, s Snapshot) error {
	buf := make([]byte, 0, 28+len(s.Data))
	buf = append(buf, "RSNP"...)
	buf = binary.BigEndian.AppendUint64(buf, s.Index)
	buf = binary.BigEndian.AppendUint64(buf, s.Term)
	buf = binary.BigEndian.AppendUint64(buf, uint64(len(s.Data)))
	buf = append(buf, s.Data...)
	buf = binary.BigEndian.AppendUint32(buf, crc32.ChecksumIEEE(buf))
	tmp := path + ".tmp"
	if err := writeFileSync(tmp, buf); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	syncDir(filepath.Dir(path))
	return nil
}

func readSnapshotFile(path string) (*Snapshot, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(b) < 32 || string(b[:4]) != "RSNP" {
		return nil, fmt.Errorf("snapshot file %s is not valid", path)
	}
	body, sum := b[:len(b)-4], binary.BigEndian.Uint32(b[len(b)-4:])
	if crc32.ChecksumIEEE(body) != sum {
		return nil, fmt.Errorf("snapshot file %s is corrupted (checksum mismatch)", path)
	}
	n := binary.BigEndian.Uint64(body[20:28])
	if uint64(len(body)-28) != n {
		return nil, fmt.Errorf("snapshot file %s has an inconsistent length", path)
	}
	return &Snapshot{Index: binary.BigEndian.Uint64(body[4:12]), Term: binary.BigEndian.Uint64(body[12:20]), Data: append([]byte(nil), body[28:]...)}, nil
}

func writeFileSync(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// syncDir makes a rename durable on systems that support fsync on directories (best effort).
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
}
