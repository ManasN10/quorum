package kv

import (
	"fmt"

	"github.com/ManasN10/quorum/raft"
)

// Status tells a client what became of its request.
type Status uint8

// Only StatusOK carries a result. After StatusRetry the request may or may not
// have happened; sending it again with the same client and sequence is safe.
const (
	StatusOK Status = iota + 1
	StatusNotLeader
	StatusRetry
	StatusOutdated
)

// Reply answers the request that was submitted with Token.
type Reply struct {
	Token  uint64
	Status Status
	Result Result
	Leader raft.NodeID // who to ask instead, if known
}

// Applied describes one executed log entry, for checkers and metrics.
type Applied struct {
	Entry   raft.Entry
	Command Command // zero for a leader's empty entry
	Outcome Outcome
}

type waitingWrite struct {
	index, term uint64
	token       uint64
}

type waitingRead struct {
	token uint64
	key   string
	index uint64 // 0 until raft confirms leadership
}

// Replica joins one raft node, one state machine and the requests waiting on
// them. It is pure. For every Output it returns, the caller must save and sync
// it, then send its messages, then pass it to Apply, in the order produced.
type Replica struct {
	Raft *raft.Node
	SM   *StateMachine

	// OnApply, if set, sees every entry as it is applied.
	OnApply func(Applied)

	// Installed counts snapshots taken over from a leader.
	Installed uint64

	snapEvery uint64
	applied   uint64
	snapIndex uint64
	writes    []waitingWrite // in log order
	reads     []waitingRead  // in arrival order
	replies   []Reply
}

// NewReplica starts from what was on disk. A snapshot is taken every snapEvery
// applied entries; 0 means never.
func NewReplica(cfg raft.Config, hs raft.HardState, snap raft.Snapshot, ents []raft.Entry, snapEvery uint64) (*Replica, error) {
	r := &Replica{Raft: raft.New(cfg, hs, snap, ents), SM: NewStateMachine(),
		snapEvery: snapEvery, applied: snap.Index, snapIndex: snap.Index}
	if snap.Index > 0 {
		if err := r.SM.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("snapshot at %d: %w", snap.Index, err)
		}
	}
	return r, nil
}

// Tick moves time on by one tick.
func (r *Replica) Tick() raft.Output { return r.Raft.Step(raft.Input{Tick: true}) }

// Receive handles a message from another server.
func (r *Replica) Receive(m *raft.Message) raft.Output { return r.Raft.Step(raft.Input{Msg: m}) }

// Submit starts a client request. Its Reply comes from a later Apply.
func (r *Replica) Submit(token uint64, c Command) raft.Output {
	if c.Op == OpGet {
		r.reads = append(r.reads, waitingRead{token: token, key: c.Key})
		return r.Raft.Step(raft.Input{ReadIndex: &raft.ReadReq{ID: token}})
	}
	out := r.Raft.Step(raft.Input{Propose: c.Encode()})
	if out.ProposedIndex == 0 {
		r.replies = append(r.replies, Reply{Token: token, Status: StatusNotLeader, Leader: r.Raft.Status().Leader})
	} else {
		r.writes = append(r.writes, waitingWrite{out.ProposedIndex, out.ProposedTerm, token})
	}
	return out
}

// Apply runs what out committed and returns the replies that are now ready.
func (r *Replica) Apply(out raft.Output) []Reply {
	if out.Restore {
		if err := r.SM.Restore(out.Snapshot.Data); err != nil {
			panic(fmt.Sprintf("kv: snapshot from leader at %d: %v", out.Snapshot.Index, err))
		}
		r.Installed++
		r.applied, r.snapIndex = out.Snapshot.Index, out.Snapshot.Index
	}
	for _, e := range out.Committed {
		r.applyEntry(e)
	}
	r.serveReads(out.ReadStates)

	st := r.Raft.Status()
	if st.State != raft.Leader || (len(r.writes) > 0 && r.writes[0].term != st.Term) {
		// No longer the leader that took these writes. They may still commit
		// under another leader, so the honest answer is "ask again".
		for _, w := range r.writes {
			r.replies = append(r.replies, Reply{Token: w.token, Status: StatusRetry, Leader: st.Leader})
		}
		r.writes = nil
	}
	replies := r.replies
	r.replies = nil
	return replies
}

func (r *Replica) applyEntry(e raft.Entry) {
	if e.Index != r.applied+1 {
		panic(fmt.Sprintf("kv: applying %d after %d", e.Index, r.applied))
	}
	r.applied = e.Index
	a := Applied{Entry: e}
	var res Result
	if len(e.Data) > 0 {
		c, err := DecodeCommand(e.Data)
		if err != nil {
			panic(fmt.Sprintf("kv: entry %d: %v", e.Index, err))
		}
		a.Command = c
		res, a.Outcome = r.SM.Apply(c)
	}
	if len(r.writes) > 0 && r.writes[0].index == e.Index {
		w := r.writes[0]
		r.writes = r.writes[1:]
		reply := Reply{Token: w.token, Status: StatusOK, Result: res}
		switch {
		case w.term != e.Term: // another leader's entry took the slot
			reply = Reply{Token: w.token, Status: StatusRetry}
		case a.Outcome == Outdated:
			reply = Reply{Token: w.token, Status: StatusOutdated}
		}
		r.replies = append(r.replies, reply)
	}
	if r.OnApply != nil {
		r.OnApply(a)
	}
}

func (r *Replica) serveReads(states []raft.ReadState) {
	for _, rs := range states {
		for i := range r.reads {
			if r.reads[i].token != rs.ID {
				continue
			}
			if rs.Lost {
				r.replies = append(r.replies, Reply{Token: rs.ID, Status: StatusNotLeader, Leader: r.Raft.Status().Leader})
				r.reads = append(r.reads[:i], r.reads[i+1:]...)
			} else {
				r.reads[i].index = rs.Index
			}
			break
		}
	}
	left := r.reads[:0]
	for _, w := range r.reads {
		if w.index != 0 && w.index <= r.applied {
			r.replies = append(r.replies, Reply{Token: w.token, Status: StatusOK, Result: r.SM.Get(w.key)})
		} else {
			left = append(left, w)
		}
	}
	r.reads = left
}

// Compact takes a snapshot if enough entries have been applied since the last
// one. The caller saves the output like any other.
func (r *Replica) Compact() (raft.Output, bool) {
	if r.snapEvery == 0 || r.applied < r.snapIndex+r.snapEvery {
		return raft.Output{}, false
	}
	r.snapIndex = r.applied
	return r.Raft.Step(raft.Input{Compact: &raft.Snapshot{Index: r.applied, Data: r.SM.Snapshot()}}), true
}

// Applied is the last entry the state machine has run.
func (r *Replica) Applied() uint64 { return r.applied }
