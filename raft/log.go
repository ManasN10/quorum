package raft

import "slices"

// raftLog is the part of the log after the last snapshot.
// ents[i].Index is always snap.Index + 1 + i.
type raftLog struct {
	snap Snapshot
	ents []Entry
}

func (l *raftLog) lastIndex() uint64 { return l.snap.Index + uint64(len(l.ents)) }

func (l *raftLog) lastTerm() uint64 {
	if len(l.ents) > 0 {
		return l.ents[len(l.ents)-1].Term
	}
	return l.snap.Term
}

// term returns the term of the entry at index i. It is not known for entries
// inside the snapshot or past the end.
func (l *raftLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.snap.Index:
		return l.snap.Term, true
	case i < l.snap.Index || i > l.lastIndex():
		return 0, false
	}
	return l.ents[i-l.snap.Index-1].Term, true
}

// slice copies entries lo..hi. A copy, because messages outlive later
// truncations of the log.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo > hi {
		return nil
	}
	return slices.Clone(l.ents[lo-l.snap.Index-1 : hi-l.snap.Index])
}

func (l *raftLog) truncateFrom(i uint64) { l.ents = l.ents[:i-l.snap.Index-1] }

// upToDate: is a log ending in (index, term) at least as current as this one?
// The later last term wins, then the longer log (section 5.4.1).
func (l *raftLog) upToDate(index, term uint64) bool {
	if term != l.lastTerm() {
		return term > l.lastTerm()
	}
	return index >= l.lastIndex()
}
