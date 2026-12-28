// Package raft is the Raft protocol as a pure state machine. One input goes
// in, one output comes out, and nothing else happens: no goroutines, sockets,
// clocks, files or maps. The caller does the work the output asks for.
//
// "Fig. 2" and section numbers in comments refer to Ongaro and Ousterhout,
// "In Search of an Understandable Consensus Algorithm (Extended Version)".
// "Dissertation" is Ongaro, "Consensus: Bridging Theory and Practice".
package raft

// NodeID numbers a server from 1. Zero means nobody.
type NodeID uint64

// None is the absence of a node: no vote, no known leader.
const None NodeID = 0

// Entry is one slot of the replicated log. An entry without data is the empty
// one a leader writes when it starts (section 8).
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// HardState must survive a crash (Fig. 2, persistent state).
type HardState struct {
	Term uint64
	Vote NodeID
}

// Snapshot replaces the log up to and including Index (section 7).
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// MsgType says what a message is.
type MsgType uint8

// Every request gets exactly one response, even when it is refused.
const (
	MsgPreVote MsgType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgAppend
	MsgAppendResp
	MsgSnapshot // answered with MsgAppendResp
)

func (t MsgType) String() string {
	return [...]string{"?", "prevote", "prevote-ok", "vote", "vote-ok", "append", "append-ok", "snapshot"}[t]
}

// IsResponse reports whether t answers a request.
func (t MsgType) IsResponse() bool {
	return t == MsgPreVoteResp || t == MsgVoteResp || t == MsgAppendResp
}

// Message is everything one server can say to another. Fields that a type
// does not use are zero.
type Message struct {
	Type     MsgType
	From, To NodeID
	Term     uint64

	// Requests: the entry just before Entries, or the candidate's last entry.
	// MsgAppendResp repeats LogIndex so the leader knows what was refused.
	LogIndex, LogTerm uint64

	Entries []Entry
	Commit  uint64

	Reject                      bool
	MatchIndex                  uint64 // highest entry known to be the same as the leader's
	ConflictTerm, ConflictIndex uint64 // where the leader should look next

	// ReadSeq numbers leadership checks for reads. Responses repeat it.
	ReadSeq uint64

	Snapshot *Snapshot
}

// ReadReq asks for the log position a linearizable read must wait for.
type ReadReq struct{ ID uint64 }

// ReadState answers a ReadReq. Once the entry at Index is applied, the read
// may be served. If Lost is set, this server could not confirm it leads.
type ReadState struct {
	ID    uint64
	Index uint64
	Lost  bool
}

// Input is one thing that happened. Exactly one field is set.
type Input struct {
	Tick      bool
	Msg       *Message
	Propose   []byte
	ReadIndex *ReadReq
	Compact   *Snapshot // the state machine at Index; Term is filled in here
}

// Output is what the caller must do, in this order: save HardState, Snapshot
// and Entries, sync them to disk, and only then send Messages and apply
// Committed. Sending first breaks safety, because a server could promise a
// vote or an entry and forget it in a crash.
type Output struct {
	HardState *HardState // nil if unchanged
	Snapshot  *Snapshot  // new snapshot to save; entries it covers can go
	Restore   bool       // Snapshot came from the leader: reset the state machine to it
	Entries   []Entry    // replaces everything from Entries[0].Index on

	Messages   []Message
	Committed  []Entry // to apply, in order, each exactly once per run of the process
	ReadStates []ReadState

	// Where a proposal was put. Zero if this server is not the leader.
	ProposedIndex, ProposedTerm uint64
}
