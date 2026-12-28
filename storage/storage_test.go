package storage

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/ManasN10/quorum/raft"
	"github.com/ManasN10/quorum/sim"
)

func ents(from uint64, terms ...uint64) []raft.Entry {
	var out []raft.Entry
	for i, t := range terms {
		out = append(out, raft.Entry{Index: from + uint64(i), Term: t, Data: []byte{byte(from) + byte(i), byte(t)}})
	}
	return out
}

func hard(term uint64, vote raft.NodeID) *raft.HardState {
	return &raft.HardState{Term: term, Vote: vote}
}

// script does everything a server does to its disk: votes, appends, an
// overwritten end, its own snapshot, and one from a leader that replaces a log
// which took a wrong turn.
var script = []raft.Output{
	{HardState: hard(1, 1), Entries: ents(1, 1)},
	{Entries: ents(2, 1, 1, 1)},
	{HardState: hard(2, 3)},
	{Entries: ents(4, 2, 2)}, // replaces entry 4
	{Snapshot: &raft.Snapshot{Index: 3, Term: 1, Data: []byte("three")}},
	{Entries: ents(6, 2)},
	{HardState: hard(5, 0), Snapshot: &raft.Snapshot{Index: 5, Term: 4, Data: []byte("five")}, Restore: true},
	{Entries: ents(6, 5, 5)},
}

func reopen(t *testing.T, dir string) State {
	t.Helper()
	s, st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	s.file.Close()
	return st
}

func same(a, b State) bool {
	return a.Hard == b.Hard && reflect.DeepEqual(a.Snapshot, b.Snapshot) &&
		len(a.Entries) == len(b.Entries) && (len(a.Entries) == 0 || reflect.DeepEqual(a.Entries, b.Entries))
}

// prefixes are all the states a crash during out may leave, by the rules of
// the simulator's disk. So the simulator and the real disk promise the same.
func prefixes(done []raft.Output, out raft.Output) []State {
	var all []State
	n := len(out.Entries)
	if out.HardState != nil {
		n++
	}
	if out.Snapshot != nil {
		n++
	}
	for k := 0; k <= n; k++ {
		var d sim.Disk
		for _, o := range done {
			d.Write(o)
			d.Sync()
		}
		d.Write(out)
		d.Crash(k)
		all = append(all, State{d.HS, d.Snap, d.Ents})
	}
	return all
}

func TestReopenGivesBackEverythingSynced(t *testing.T) {
	dir := t.TempDir()
	s, _, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i, out := range script {
		if err := errors.Join(s.Save(out), s.Sync()); err != nil {
			t.Fatal(err)
		}
		all := prefixes(script[:i], out)
		if got, want := reopen(t, dir), all[len(all)-1]; !same(got, want) {
			t.Fatalf("after step %d: got %+v, want %+v", i, got, want)
		}
	}
}

// Stop before every single change to the disk, then reopen.
func TestCrashBetweenAnyTwoWrites(t *testing.T) {
	crash := errors.New("crash")
	points := 0
	for stopAt := 0; ; stopAt++ {
		dir := t.TempDir()
		s, _, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		n, where := 0, ""
		s.step = func(what string) error {
			n++
			if n > stopAt {
				where = what
				return crash
			}
			return nil
		}
		i := 0
		for ; i < len(script); i++ {
			if s.Save(script[i]) != nil || s.Sync() != nil {
				break
			}
		}
		s.file.Close()
		if i == len(script) {
			break
		}
		points++
		if err := s.Save(script[i]); !errors.Is(err, crash) {
			t.Fatal("storage went on after an error")
		}
		got, ok := reopen(t, dir), false
		for _, want := range prefixes(script[:i], script[i]) {
			ok = ok || same(got, want)
		}
		if !ok {
			t.Fatalf("crash before %q in step %d left %+v", where, i, got)
		}
	}
	if points < 20 {
		t.Fatalf("only %d crash points", points)
	}
}

// Cut the log at every byte, as a power loss can.
func TestTornLogEnd(t *testing.T) {
	src := t.TempDir()
	s, _, err := Open(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, out := range script[:4] {
		if err := errors.Join(s.Save(out), s.Sync()); err != nil {
			t.Fatal(err)
		}
	}
	log, err := os.ReadFile(filepath.Join(src, walName))
	if err != nil {
		t.Fatal(err)
	}
	for cut := range log {
		for _, junk := range [][]byte{nil, {0xff}, make([]byte, 40)} {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, walName), append(log[:cut:cut], junk...), 0o644); err != nil {
				t.Fatal(err)
			}
			got, ok := reopen(t, dir), false
			for i := range 4 {
				for _, want := range prefixes(script[:i], script[i]) {
					ok = ok || same(got, want)
				}
			}
			if !ok {
				t.Fatalf("cut at byte %d of %d left %+v", cut, len(log), got)
			}
			// It must go on from there.
			s, st, err := Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			next := uint64(len(st.Entries)) + 1
			if err := errors.Join(s.Save(raft.Output{Entries: ents(next, 9)}), s.Close()); err != nil {
				t.Fatal(err)
			}
			if after := reopen(t, dir); len(after.Entries) != int(next) {
				t.Fatalf("cut at %d: new entry was lost behind the damage", cut)
			}
		}
	}
}

func TestDamagedSnapshotIsAnError(t *testing.T) {
	dir := t.TempDir()
	b := snapshotFile(raft.Snapshot{Index: 3, Term: 1, Data: []byte("x")})
	b[len(b)-1] ^= 1
	if err := os.WriteFile(filepath.Join(dir, snapName), b, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Open(dir); err == nil {
		t.Fatal("opened with a damaged snapshot")
	}
}
