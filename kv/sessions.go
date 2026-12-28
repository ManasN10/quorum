package kv

import (
	"maps"
	"slices"
)

// session is the last request a client had executed, and its result. A client
// has one request open at a time, so one is enough.
type session struct {
	seq    uint64
	result Result
}

// sessions is part of the replicated state and of every snapshot. If it were
// not, a retry after a restart or a snapshot would run twice.
type sessions map[string]session

// lookup returns Executed if the request is new and should run.
func (s sessions) lookup(client string, seq uint64) (Result, Outcome) {
	last, ok := s[client]
	switch {
	case !ok || seq > last.seq:
		return Result{}, Executed
	case seq == last.seq:
		return last.result, Repeated
	}
	return Result{}, Outdated
}

func (s sessions) encode(e *encoder) {
	e.num(uint64(len(s)))
	for _, c := range slices.Sorted(maps.Keys(s)) {
		v := s[c]
		e.str(c)
		e.num(v.seq)
		e.flag(v.result.OK)
		e.flag(v.result.Found)
		e.str(v.result.Value)
	}
}

func decodeSessions(d *decoder) sessions {
	s := sessions{}
	for n := d.num(); n > 0 && d.err == nil; n-- {
		c := d.str()
		s[c] = session{d.num(), Result{OK: d.flag(), Found: d.flag(), Value: d.str()}}
	}
	return s
}
