// Package storage keeps one server's durable state in two files: a log of
// checksummed records that only grows, and the latest snapshot.
//
// A crash can cut off the end of the log. Opening it keeps every record up to
// the first damaged one, which is exactly what a sync had confirmed, or a
// little more.
package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"github.com/ManasN10/quorum/raft"
)

const (
	walName  = "wal"
	snapName = "snapshot"

	recBase  = 1 // index and term just before the first entry in this file
	recState = 2 // term and vote
	recEntry = 3 // index, term, data; replaces everything from index on

	maxRecord = 64 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// State is what a server knew before it stopped.
type State struct {
	Hard     raft.HardState
	Snapshot raft.Snapshot
	Entries  []raft.Entry
}

// Storage writes raft output to disk. After any error it refuses to go on,
// because a server that cannot remember its vote is dangerous.
type Storage struct {
	dir   string
	file  *os.File
	w     *bufio.Writer
	state State // same as the files, to rewrite the log after a snapshot
	dirty bool
	err   error

	// step, if set, runs before every change to the disk. Tests use it to
	// stop the world there.
	step func(what string) error
}

// Open reads dir, creating it if needed, and returns what it held.
func Open(dir string) (*Storage, State, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, State{}, err
	}
	s := &Storage{dir: dir}
	if err := s.load(); err != nil {
		return nil, State{}, fmt.Errorf("storage: open %s: %w", dir, err)
	}
	st := s.state
	st.Entries = slices.Clone(st.Entries)
	return s, st, nil
}

func (s *Storage) load() error {
	snap, err := readSnapshot(filepath.Join(s.dir, snapName))
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(s.dir, walName), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	s.file = f
	hs, base, ents, good, err := readLog(f)
	if err != nil {
		return err
	}
	if base.Index > snap.Index {
		return fmt.Errorf("log starts after entry %d but the snapshot ends at %d", base.Index, snap.Index)
	}
	s.state = State{Hard: hs, Snapshot: snap, Entries: dropCovered(ents, base, snap)}

	// Cut off a damaged end, so that new records do not land behind it.
	if err := f.Truncate(good); err != nil {
		return err
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	s.w = bufio.NewWriterSize(f, 1<<16)
	return syncDir(s.dir)
}

// dropCovered keeps the entries after a snapshot, if the log leads up to that
// snapshot. If its entry there has another term, the log took a wrong turn and
// all of it goes.
func dropCovered(ents []raft.Entry, base, snap raft.Snapshot) []raft.Entry {
	if snap.Index == base.Index {
		return ents
	}
	i := snap.Index - base.Index - 1
	if i < uint64(len(ents)) && ents[i].Term == snap.Term {
		return slices.Clone(ents[i+1:])
	}
	return nil
}

// Save writes the durable part of out. It is not safe on disk before Sync.
func (s *Storage) Save(out raft.Output) error {
	if s.err != nil {
		return s.err
	}
	if out.HardState != nil {
		s.state.Hard = *out.HardState
		s.record(stateRecord(s.state.Hard))
	}
	if out.Snapshot != nil {
		s.saveSnapshot(*out.Snapshot)
	}
	if len(out.Entries) > 0 {
		keep := out.Entries[0].Index - s.state.Snapshot.Index - 1
		s.state.Entries = append(s.state.Entries[:keep], out.Entries...)
		for _, e := range out.Entries {
			s.record(entryRecord(e))
		}
	}
	return s.err
}

// Sync makes everything saved so far survive a crash.
func (s *Storage) Sync() error {
	if s.err != nil || !s.dirty {
		return s.err
	}
	s.do("write log", s.w.Flush)
	s.do("sync log", s.file.Sync)
	s.dirty = false
	return s.err
}

// Close syncs and closes the files.
func (s *Storage) Close() error { return errors.Join(s.Sync(), s.file.Close()) }

// do runs one change to the disk, unless an earlier one failed.
func (s *Storage) do(what string, f func() error) {
	if s.err != nil {
		return
	}
	if s.step != nil {
		if s.err = s.step(what); s.err != nil {
			return
		}
	}
	if err := f(); err != nil {
		s.err = fmt.Errorf("storage: %s: %w", what, err)
	}
}

func (s *Storage) record(b []byte) {
	if s.err == nil {
		s.dirty = true
		if _, err := s.w.Write(b); err != nil {
			s.err = fmt.Errorf("storage: write log: %w", err)
		}
	}
}

// saveSnapshot puts the snapshot in place first and then replaces the log with
// a shorter one. Each file is written under another name, synced and renamed,
// so a crash leaves the old or the new one, never half of one.
//
// Anything already waiting is synced before that. Otherwise a crash could keep
// a snapshot from a newer term and forget the term itself.
func (s *Storage) saveSnapshot(snap raft.Snapshot) {
	if s.Sync() != nil {
		return
	}
	s.state.Entries = dropCovered(s.state.Entries, s.state.Snapshot, snap)
	s.state.Snapshot = snap
	if f := s.replace(snapName, snapshotFile(snap)); f != nil {
		f.Close()
	}

	b := baseRecord(snap)
	b = append(b, stateRecord(s.state.Hard)...)
	for _, e := range s.state.Entries {
		b = append(b, entryRecord(e)...)
	}
	f := s.replace(walName, b)
	if s.err != nil {
		if f != nil {
			f.Close()
		}
		return
	}
	s.file.Close()
	s.file = f
	s.w.Reset(f)
}

func (s *Storage) replace(name string, content []byte) *os.File {
	path := filepath.Join(s.dir, name)
	var f *os.File
	s.do("create new "+name, func() (err error) {
		f, err = os.Create(path + ".tmp")
		return err
	})
	s.do("write new "+name, func() error { _, err := f.Write(content); return err })
	s.do("sync new "+name, func() error { return f.Sync() })
	s.do("rename new "+name, func() error { return os.Rename(path+".tmp", path) })
	s.do("sync folder", func() error { return syncDir(s.dir) })
	return f
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// frame wraps a record as length, checksum, body.
func frame(body []byte) []byte {
	b := make([]byte, 8, 8+len(body))
	binary.LittleEndian.PutUint32(b, uint32(len(body)))
	binary.LittleEndian.PutUint32(b[4:], crc32.Checksum(body, castagnoli))
	return append(b, body...)
}

func twoNumbers(kind byte, a, b uint64) []byte {
	body := binary.LittleEndian.AppendUint64([]byte{kind}, a)
	return binary.LittleEndian.AppendUint64(body, b)
}

func baseRecord(s raft.Snapshot) []byte   { return frame(twoNumbers(recBase, s.Index, s.Term)) }
func stateRecord(h raft.HardState) []byte { return frame(twoNumbers(recState, h.Term, uint64(h.Vote))) }
func entryRecord(e raft.Entry) []byte {
	return frame(append(twoNumbers(recEntry, e.Index, e.Term), e.Data...))
}

func snapshotFile(s raft.Snapshot) []byte {
	return frame(append(twoNumbers(recBase, s.Index, s.Term), s.Data...))
}

// readFrame returns the next record, or false at the end or at damage.
func readFrame(r io.Reader) ([]byte, bool) {
	var head [8]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return nil, false
	}
	n := binary.LittleEndian.Uint32(head[:])
	if n < 17 || n > maxRecord {
		return nil, false
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, false
	}
	return body, crc32.Checksum(body, castagnoli) == binary.LittleEndian.Uint32(head[4:])
}

// readLog replays the log. good is the length of its undamaged part.
func readLog(r io.Reader) (hs raft.HardState, base raft.Snapshot, ents []raft.Entry, good int64, err error) {
	br := bufio.NewReader(r)
	for {
		body, ok := readFrame(br)
		if !ok {
			return hs, base, ents, good, nil
		}
		a, b := binary.LittleEndian.Uint64(body[1:]), binary.LittleEndian.Uint64(body[9:])
		switch body[0] {
		case recBase:
			base, ents = raft.Snapshot{Index: a, Term: b}, nil
		case recState:
			hs = raft.HardState{Term: a, Vote: raft.NodeID(b)}
		case recEntry:
			if a <= base.Index || a > base.Index+uint64(len(ents))+1 {
				return hs, base, ents, good, fmt.Errorf("entry %d does not follow %d", a, base.Index+uint64(len(ents)))
			}
			e := raft.Entry{Index: a, Term: b}
			if len(body) > 17 {
				e.Data = body[17:]
			}
			ents = append(ents[:a-base.Index-1], e)
		default:
			return hs, base, ents, good, fmt.Errorf("unknown record type %d", body[0])
		}
		good += int64(8 + len(body))
	}
}

func readSnapshot(path string) (raft.Snapshot, error) {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return raft.Snapshot{}, nil
	}
	if err != nil {
		return raft.Snapshot{}, err
	}
	defer f.Close()
	body, ok := readFrame(f)
	if !ok {
		return raft.Snapshot{}, errors.New("the snapshot is damaged")
	}
	return raft.Snapshot{Index: binary.LittleEndian.Uint64(body[1:]),
		Term: binary.LittleEndian.Uint64(body[9:]), Data: body[17:]}, nil
}
