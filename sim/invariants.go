package sim

import (
	"fmt"
	"hash/maphash"

	"github.com/ManasN10/quorum/kv"
	"github.com/ManasN10/quorum/raft"
)

// Violation is a broken safety property.
type Violation struct{ Rule, Detail string }

func (v Violation) Error() string { return v.Rule + ": " + v.Detail }

func fail(rule, format string, args ...any) {
	panic(Violation{rule, fmt.Sprintf(format, args...)})
}

// The five properties of Fig. 3, and three more that this project promises.
const (
	ElectionSafety     = "election safety"
	LeaderAppendOnly   = "leader append-only"
	LogMatching        = "log matching"
	LeaderCompleteness = "leader completeness"
	StateMachineSafety = "state machine safety"
	Durability         = "persist before send"
	ExactlyOnce        = "exactly once"
	Linearizability    = "linearizability"
	Liveness           = "progress after healing"
	Internal           = "internal check"
)

type entryKey struct{ index, term uint64 }

type entryFact struct{ prevTerm, sum uint64 }

type committed struct{ term, sum uint64 }

type votePromise struct {
	node raft.NodeID
	term uint64
}

type requestID struct {
	client string
	seq    uint64
}

// Checker watches every server from outside. It runs after every step of
// every server, and keeps its own copy of each log instead of trusting theirs.
//
// Checking whole logs after every step would be slow, so it uses what changed:
// the first time an entry (index, term) is seen anywhere, its content and the
// term before it are written down, and every later copy must agree. By
// induction that is log matching. Whole logs are compared with the copies at
// every election and at the end of the run.
type Checker struct {
	seed      maphash.Seed
	leaders   map[uint64]raft.NodeID // term -> the only leader it may have
	facts     map[entryKey]entryFact
	log       []committed // log[i] is the committed entry i+1
	logTerm   []uint64    // the term in which entry i+1 was first committed
	votes     map[votePromise]raft.NodeID
	executed  map[requestID]uint64
	snapshots map[uint64]uint64 // index -> sum of the state there
	nodes     []watched
	Checks    uint64
}

// watched is the checker's copy of one server.
type watched struct {
	raft   *raft.Node // nil while down
	before raft.Status
	base   uint64
	terms  []uint64 // terms of entries after base
}

func newChecker(n int) *Checker {
	return &Checker{
		seed:      maphash.MakeSeed(), // sums are only compared inside one run
		leaders:   map[uint64]raft.NodeID{},
		facts:     map[entryKey]entryFact{},
		votes:     map[votePromise]raft.NodeID{},
		executed:  map[requestID]uint64{},
		snapshots: map[uint64]uint64{},
		nodes:     make([]watched, n),
	}
}

func (c *Checker) sum(b []byte) uint64 { return maphash.Bytes(c.seed, b) }

// started is called when a server boots from its disk.
func (c *Checker) started(i int, r *raft.Node) {
	st := r.Status()
	w := &c.nodes[i]
	*w = watched{raft: r, before: st, base: st.SnapIndex}
	c.snapshotAt(i, st.SnapIndex, st.SnapTerm)
	prev := st.SnapTerm
	for _, e := range r.Log() {
		c.entry(i, e, prev)
		w.terms = append(w.terms, e.Term)
		prev = e.Term
	}
}

func (c *Checker) stopped(i int) { c.nodes[i].raft = nil }

// entry checks one stored entry against every other copy of it.
func (c *Checker) entry(node int, e raft.Entry, prevTerm uint64) {
	k, f := entryKey{e.Index, e.Term}, entryFact{prevTerm, c.sum(e.Data)}
	if old, ok := c.facts[k]; ok && old != f {
		fail(LogMatching, "node %d stored entry %d of term %d with a different history", node+1, e.Index, e.Term)
	}
	c.facts[k] = f
}

func (c *Checker) snapshotAt(node int, index, term uint64) {
	if index == 0 {
		return
	}
	if index > uint64(len(c.log)) || c.log[index-1].term != term {
		fail(StateMachineSafety, "node %d has a snapshot of uncommitted entry %d, term %d", node+1, index, term)
	}
}

// stepped is called after every raft step, before anything is saved or sent.
func (c *Checker) stepped(i int, out raft.Output) {
	c.Checks++
	w := &c.nodes[i]
	st, was := w.raft.Status(), w.before
	w.before = st

	if st.Term < was.Term || (st.Term == was.Term && was.Vote != raft.None && st.Vote != was.Vote) {
		fail(ElectionSafety, "node %d went back from term %d vote %d to term %d vote %d", i+1, was.Term, was.Vote, st.Term, st.Vote)
	}

	stillLeader := was.State == raft.Leader && st.State == raft.Leader && was.Term == st.Term
	if stillLeader && (st.LastIndex < was.LastIndex || out.Restore ||
		(len(out.Entries) > 0 && out.Entries[0].Index != was.LastIndex+1)) {
		fail(LeaderAppendOnly, "node %d changed its log while leading term %d", i+1, st.Term)
	}

	c.copyLog(i, out)

	if st.State == raft.Leader && !stillLeader {
		if other, ok := c.leaders[st.Term]; ok && other != st.ID {
			fail(ElectionSafety, "nodes %d and %d both lead term %d", other, st.ID, st.Term)
		}
		c.leaders[st.Term] = st.ID
		c.compareLog(i)
		for idx := st.SnapIndex + 1; idx <= uint64(len(c.log)); idx++ {
			c.leaderHas(i, st, idx)
		}
	}
	c.commit(i, was, st)
}

// copyLog replays the output on the checker's copy of the log.
func (c *Checker) copyLog(i int, out raft.Output) {
	w := &c.nodes[i]
	if s := out.Snapshot; s != nil {
		c.snapshotAt(i, s.Index, s.Term)
		if out.Restore {
			w.terms = w.terms[:0]
		} else {
			w.terms = append([]uint64(nil), w.terms[s.Index-w.base:]...)
		}
		w.base = s.Index
	}
	if len(out.Entries) == 0 {
		return
	}
	first := out.Entries[0].Index
	if first <= w.base || first > w.base+uint64(len(w.terms))+1 {
		fail(Internal, "node %d saved entry %d with log %d..%d", i+1, first, w.base, w.base+uint64(len(w.terms)))
	}
	w.terms = w.terms[:first-w.base-1]
	prev := w.raft.Status().SnapTerm
	if len(w.terms) > 0 {
		prev = w.terms[len(w.terms)-1]
	}
	for _, e := range out.Entries {
		c.entry(i, e, prev)
		w.terms = append(w.terms, e.Term)
		prev = e.Term
	}
}

// compareLog checks a server's real log, entry by entry, against the copy.
func (c *Checker) compareLog(i int) {
	w := &c.nodes[i]
	ents := w.raft.Log()
	if len(ents) != len(w.terms) || w.raft.Status().SnapIndex != w.base {
		fail(Internal, "node %d log does not match what it said it saved", i+1)
	}
	prev := w.raft.Status().SnapTerm
	for j, e := range ents {
		if e.Index != w.base+uint64(j)+1 || e.Term != w.terms[j] {
			fail(Internal, "node %d entry %d changed without being saved", i+1, e.Index)
		}
		c.entry(i, e, prev)
		prev = e.Term
	}
}

// leaderHas checks leader completeness for one entry: whatever was committed in
// an earlier term must be in this leader's log. A candidate can also win late,
// on delayed votes, after a newer term has already committed more. That leader
// is harmless and owes nothing for the newer term.
func (c *Checker) leaderHas(i int, st raft.Status, idx uint64) {
	w := &c.nodes[i]
	if idx <= w.base || c.logTerm[idx-1] >= st.Term {
		return // covered by a snapshot, which was checked when it was taken
	}
	want := c.log[idx-1]
	if idx > st.LastIndex || w.terms[idx-w.base-1] != want.term {
		fail(LeaderCompleteness, "node %d leads term %d without committed entry %d of term %d", i+1, st.Term, idx, want.term)
	}
}

// commit looks at entries this server newly considers committed.
func (c *Checker) commit(i int, was, st raft.Status) {
	if st.Commit < was.Commit {
		fail(StateMachineSafety, "node %d commit index fell from %d to %d", i+1, was.Commit, st.Commit)
	}
	if st.Commit > st.LastIndex {
		fail(StateMachineSafety, "node %d committed %d past its last entry %d", i+1, st.Commit, st.LastIndex)
	}
	ents := c.nodes[i].raft.Log()
	for idx := max(was.Commit, st.SnapIndex) + 1; idx <= st.Commit; idx++ {
		e := ents[idx-st.SnapIndex-1]
		now := committed{e.Term, c.sum(e.Data)}
		if idx <= uint64(len(c.log)) {
			if c.log[idx-1] != now {
				fail(StateMachineSafety, "node %d committed entry %d of term %d, others have term %d", i+1, idx, e.Term, c.log[idx-1].term)
			}
			continue
		}
		c.log = append(c.log, now)
		c.logTerm = append(c.logTerm, st.Term)
		for j := range c.nodes { // leaders of later terms must already have it
			if w := &c.nodes[j]; w.raft != nil {
				if o := w.raft.Status(); o.State == raft.Leader && o.Term > st.Term {
					c.leaderHas(j, o, idx)
				}
			}
		}
	}
}

// sent is called for every message as it leaves, when all saves are done. A
// server that handles several inputs per sync may already have saved a newer
// term by then. Its older promises are still sound: they came first, and
// nothing between them and the newer term was visible to anyone.
func (c *Checker) sent(i int, m *raft.Message, d *Disk) {
	if m.Reject {
		return
	}
	switch m.Type {
	case raft.MsgVoteResp:
		if d.HS.Term < m.Term || (d.HS.Term == m.Term && d.HS.Vote != m.To) {
			fail(Durability, "node %d sent a vote for term %d that is not on disk", i+1, m.Term)
		}
		p := votePromise{m.From, m.Term}
		if other, ok := c.votes[p]; ok && other != m.To {
			fail(ElectionSafety, "node %d voted for %d and %d in term %d", i+1, other, m.To, m.Term)
		}
		c.votes[p] = m.To
	case raft.MsgAppendResp:
		if d.HS.Term <= m.Term && m.MatchIndex > d.Last() {
			fail(Durability, "node %d confirmed entry %d with only %d on disk", i+1, m.MatchIndex, d.Last())
		}
	}
}

// applied is called for every entry a state machine runs.
func (c *Checker) applied(i int, a kv.Applied) {
	idx := a.Entry.Index
	if idx > uint64(len(c.log)) || c.log[idx-1] != (committed{a.Entry.Term, c.sum(a.Entry.Data)}) {
		fail(StateMachineSafety, "node %d applied an entry %d that is not the committed one", i+1, idx)
	}
	if a.Command.Op == 0 || a.Outcome != kv.Executed {
		return
	}
	r := requestID{a.Command.Client, a.Command.Seq}
	if first, ok := c.executed[r]; ok && first != idx {
		fail(ExactlyOnce, "request %s/%d ran at entry %d and again at %d", r.client, r.seq, first, idx)
	}
	c.executed[r] = idx
}

// state compares whole state machines that have applied the same entries.
func (c *Checker) state(i int, index uint64, data []byte) {
	s := c.sum(data)
	if old, ok := c.snapshots[index]; ok && old != s {
		fail(StateMachineSafety, "node %d has a different state after entry %d", i+1, index)
	}
	c.snapshots[index] = s
}
