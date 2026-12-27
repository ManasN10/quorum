package raft

import (
	"fmt"
	"slices"
)

// State is the role a server plays.
type State uint8

// The three states of section 5.1, plus the trial candidate of pre-vote.
const (
	Follower State = iota
	PreCandidate
	Candidate
	Leader
)

func (s State) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[s]
}

// Config never changes while a server runs.
type Config struct {
	ID    NodeID
	Peers []NodeID // every server in the cluster, this one included

	// A server that hears nothing for a random time between ElectionTicks and
	// twice that calls an election.
	ElectionTicks  int
	HeartbeatTicks int
	MaxEntries     int    // most entries in one append
	Seed           uint64 // for election timeouts only
}

// Node is one server.
type Node struct {
	cfg  Config
	self int // position of cfg.ID in cfg.Peers

	// Durable.
	term uint64
	vote NodeID
	log  raftLog

	// Rebuilt after a crash.
	state   State
	leader  NodeID
	commit  uint64
	handed  uint64 // last entry given to the caller to apply
	elapsed int    // ticks since this server last heard from a leader or voted
	timeout int
	rng     uint64

	votes []vote

	// Leader only.
	peers        []progress
	hbElapsed    int
	checkElapsed int
	termStart    uint64 // index of the empty entry that opened this term
	readSeq      uint64
	readOpen     bool
	reads        []pendingRead

	out Output
}

type vote uint8

const (
	noAnswer vote = iota
	granted
	refused
)

// progress is what a leader knows about one follower (Fig. 2, volatile state
// on leaders).
type progress struct {
	next, match uint64
	inflight    bool   // an append with entries is unanswered
	sentTo      uint64 // last entry in that append
	snapWait    int    // ticks before a snapshot may be sent again
	active      bool   // answered since the last leadership check
	readSeq     uint64
}

// New starts a server from what it had on disk. All arguments but cfg are zero
// on first boot.
func New(cfg Config, hs HardState, snap Snapshot, entries []Entry) *Node {
	n := &Node{
		cfg:    cfg,
		self:   slices.Index(cfg.Peers, cfg.ID),
		term:   hs.Term,
		vote:   hs.Vote,
		log:    raftLog{snap: snap, ents: slices.Clone(entries)},
		commit: snap.Index,
		handed: snap.Index,
		rng:    cfg.Seed ^ uint64(cfg.ID)<<32,
		votes:  make([]vote, len(cfg.Peers)),
		peers:  make([]progress, len(cfg.Peers)),
	}
	if n.self < 0 || cfg.ElectionTicks <= cfg.HeartbeatTicks || cfg.HeartbeatTicks < 1 || cfg.MaxEntries < 1 {
		panic(fmt.Sprintf("raft: bad config %+v", cfg))
	}
	n.resetTimer()
	return n
}

// Step feeds in one input and returns what to do about it.
func (n *Node) Step(in Input) Output {
	n.out = Output{}
	before := HardState{n.term, n.vote}
	switch {
	case in.Tick:
		n.tick()
	case in.Msg != nil:
		n.receive(in.Msg)
	case in.Propose != nil:
		n.propose(in.Propose)
	case in.ReadIndex != nil:
		n.readIndex(in.ReadIndex.ID)
	case in.Compact != nil:
		n.compact(in.Compact)
	}
	if now := (HardState{n.term, n.vote}); now != before {
		n.out.HardState = &now
	}
	if n.commit > n.handed {
		n.out.Committed = n.log.slice(n.handed+1, n.commit)
		n.handed = n.commit
	}
	out := n.out
	n.out = Output{}
	return out
}

func (n *Node) tick() {
	if n.state == Leader {
		n.leaderTick()
		return
	}
	n.elapsed++
	if n.elapsed >= n.timeout {
		n.preCampaign()
	}
}

func (n *Node) receive(m *Message) {
	switch {
	case m.Term > n.term:
		// Fig. 2, all servers: a newer term makes anyone a follower. Pre-votes
		// name a term that nobody has started, so they are the exception.
		if m.Type != MsgPreVote && (m.Type != MsgPreVoteResp || m.Reject) {
			n.becomeFollower(m.Term, None)
		}
	case m.Term < n.term:
		// Fig. 2, RequestVote 1 and AppendEntries 1: refuse old terms. The
		// answer carries the newer term, so the sender catches up.
		switch m.Type {
		case MsgPreVote:
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		case MsgAppend, MsgSnapshot:
			n.send(Message{Type: MsgAppendResp, To: m.From, Reject: true})
		}
		return
	}
	switch m.Type {
	case MsgPreVote:
		n.onPreVote(m)
	case MsgPreVoteResp:
		n.onPreVoteResp(m)
	case MsgVote:
		n.onVote(m)
	case MsgVoteResp:
		n.onVoteResp(m)
	case MsgAppend:
		n.onAppend(m)
	case MsgAppendResp:
		n.onAppendResp(m)
	case MsgSnapshot:
		n.onSnapshot(m)
	}
}

// send fills in the sender, and the current term unless one is set.
func (n *Node) send(m Message) {
	m.From = n.cfg.ID
	if m.Term == 0 {
		m.Term = n.term
	}
	n.out.Messages = append(n.out.Messages, m)
}

// appendEntry adds an entry to the leader's own log.
func (n *Node) appendEntry(data []byte) Entry {
	e := Entry{Index: n.log.lastIndex() + 1, Term: n.term, Data: data}
	n.log.ents = append(n.log.ents, e)
	n.out.Entries = append(n.out.Entries, e)
	n.peers[n.self].match = e.Index
	return e
}

func (n *Node) quorum() int { return len(n.cfg.Peers)/2 + 1 }

func (n *Node) peerIndex(id NodeID) int { return slices.Index(n.cfg.Peers, id) }

// resetTimer restarts the election timer with a new random length, so that
// split votes are rare (section 5.2).
func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.cfg.ElectionTicks + int(n.random()%uint64(n.cfg.ElectionTicks))
}

// random is SplitMix64. The core carries its own generator so that a seed
// fully decides what it does.
func (n *Node) random() uint64 {
	n.rng += 0x9e3779b97f4a7c15
	z := n.rng
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// Status is a read-only view for metrics, tests and the invariant checker.
type Status struct {
	ID        NodeID
	State     State
	Term      uint64
	Vote      NodeID
	Leader    NodeID
	Commit    uint64
	LastIndex uint64
	SnapIndex uint64
	SnapTerm  uint64
}

// Status describes the server now.
func (n *Node) Status() Status {
	return Status{n.cfg.ID, n.state, n.term, n.vote, n.leader, n.commit,
		n.log.lastIndex(), n.log.snap.Index, n.log.snap.Term}
}

// Log is the server's live log after its snapshot. Callers must not change it.
func (n *Node) Log() []Entry { return n.log.ents }
