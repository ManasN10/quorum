package raft

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"strings"
	"testing"
)

var three = []NodeID{1, 2, 3}

func node(id NodeID, peers []NodeID, hs HardState, terms ...uint64) *Node {
	return New(Config{ID: id, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, MaxEntries: 100, Seed: 1},
		hs, Snapshot{}, log(terms...))
}

// log makes entries 1..n with the given terms.
func log(terms ...uint64) []Entry {
	var es []Entry
	for i, t := range terms {
		es = append(es, Entry{Index: uint64(i + 1), Term: t, Data: []byte{byte(i), byte(t)}})
	}
	return es
}

func terms(n *Node) []uint64 {
	var ts []uint64
	for _, e := range n.Log() {
		ts = append(ts, e.Term)
	}
	return ts
}

func one(t *testing.T, out Output) Message {
	t.Helper()
	if len(out.Messages) != 1 {
		t.Fatalf("messages = %+v, want one", out.Messages)
	}
	return out.Messages[0]
}

// tickUntil runs the clock until the node reaches a state.
func tickUntil(t *testing.T, n *Node, want State) Output {
	t.Helper()
	for range 100 {
		if out := n.Step(Input{Tick: true}); n.state == want {
			return out
		}
	}
	t.Fatalf("still %s after 100 ticks", n.state)
	return Output{}
}

// lead makes n leader with the help of voter.
func lead(t *testing.T, n *Node, voter NodeID) Output {
	t.Helper()
	tickUntil(t, n, PreCandidate)
	n.Step(Input{Msg: &Message{Type: MsgPreVoteResp, From: voter, To: n.cfg.ID, Term: n.term + 1}})
	out := n.Step(Input{Msg: &Message{Type: MsgVoteResp, From: voter, To: n.cfg.ID, Term: n.term}})
	if n.state != Leader {
		t.Fatalf("state = %s, want leader", n.state)
	}
	return out
}

func TestVote(t *testing.T) {
	tests := []struct {
		name         string
		hs           HardState
		log          []uint64
		term         uint64
		from         NodeID
		index, lterm uint64
		grant        bool
		wantTerm     uint64
		wantVote     NodeID
	}{
		{"first come, first served", HardState{2, None}, []uint64{1}, 2, 2, 1, 1, true, 2, 2},
		{"same candidate asks again", HardState{2, 2}, []uint64{1}, 2, 2, 1, 1, true, 2, 2},
		{"already voted for another", HardState{2, 3}, []uint64{1}, 2, 2, 1, 1, false, 2, 3},
		{"new term clears the vote", HardState{2, 3}, []uint64{1}, 3, 2, 1, 1, true, 3, 2},
		{"old term", HardState{5, None}, nil, 4, 2, 9, 4, false, 5, None},
		{"candidate log is shorter", HardState{2, None}, []uint64{1, 1}, 3, 2, 1, 1, false, 3, None},
		{"candidate last term is older", HardState{2, None}, []uint64{1, 2}, 3, 2, 9, 1, false, 3, None},
		{"candidate is shorter but newer", HardState{2, None}, []uint64{1, 1, 1}, 3, 2, 1, 2, true, 3, 2},
	}
	for _, tt := range tests {
		n := node(1, three, tt.hs, tt.log...)
		m := one(t, n.Step(Input{Msg: &Message{Type: MsgVote, From: tt.from, To: 1, Term: tt.term, LogIndex: tt.index, LogTerm: tt.lterm}}))
		if m.Type != MsgVoteResp || m.Reject == tt.grant || m.Term != tt.wantTerm {
			t.Errorf("%s: answer %+v", tt.name, m)
		}
		if n.term != tt.wantTerm || n.vote != tt.wantVote {
			t.Errorf("%s: term %d vote %d, want %d %d", tt.name, n.term, n.vote, tt.wantTerm, tt.wantVote)
		}
	}
}

func TestPreVoteChangesNothing(t *testing.T) {
	n := node(1, three, HardState{2, 3}, 1)
	ask := &Message{Type: MsgPreVote, From: 2, To: 1, Term: 3, LogIndex: 1, LogTerm: 1}
	out := n.Step(Input{Msg: ask})
	if m := one(t, out); m.Reject || out.HardState != nil || n.term != 2 || n.vote != 3 {
		t.Fatalf("answer %+v, state %+v", m, n.Status())
	}
	// With a live leader the answer is no.
	n.Step(Input{Msg: &Message{Type: MsgAppend, From: 3, To: 1, Term: 2, LogIndex: 1, LogTerm: 1}})
	if m := one(t, n.Step(Input{Msg: ask})); !m.Reject {
		t.Fatal("pre-vote granted while the leader is alive")
	}
	// Once the leader has been silent long enough, it is yes again.
	for range 10 {
		n.Step(Input{Tick: true})
	}
	if m := one(t, n.Step(Input{Msg: ask})); m.Reject {
		t.Fatal("pre-vote refused after the leader went silent")
	}
}

func TestIsolatedNodeKeepsItsTerm(t *testing.T) {
	n := node(1, three, HardState{4, None}, 1)
	for range 1000 {
		n.Step(Input{Tick: true})
	}
	if n.term != 4 {
		t.Fatalf("term grew to %d without a majority", n.term)
	}
}

func TestAppend(t *testing.T) {
	es := func(from uint64, ts ...uint64) []Entry {
		out := log(append(make([]uint64, from-1), ts...)...)
		return out[from-1:]
	}
	tests := []struct {
		name        string
		log         []uint64
		term        uint64
		prev, pterm uint64
		ents        []Entry
		commit      uint64
		want        []uint64
		reject      bool
		match       uint64
		cterm, cidx uint64
		wantCommit  uint64
	}{
		{"onto an empty log", nil, 3, 0, 0, es(1, 1, 3), 1, []uint64{1, 3}, false, 2, 0, 0, 1},
		{"old term", []uint64{1}, 2, 1, 1, es(2, 2), 2, []uint64{1}, true, 0, 0, 0, 0},
		{"gap", []uint64{1}, 3, 5, 3, es(6, 3), 6, []uint64{1}, true, 0, 0, 2, 0},
		{"previous term differs", []uint64{1, 2, 2, 2}, 3, 4, 3, nil, 4, []uint64{1, 2, 2, 2}, true, 0, 2, 2, 0},
		{"conflict is cut off", []uint64{1, 1, 2, 2}, 3, 2, 1, es(3, 3), 3, []uint64{1, 1, 3}, false, 3, 0, 0, 3},
		{"repeat does not shorten", []uint64{1, 1, 3, 3}, 3, 1, 1, es(2, 1), 2, []uint64{1, 1, 3, 3}, false, 2, 0, 0, 2},
		{"heartbeat commits only what matches", []uint64{1, 1, 2}, 3, 2, 1, nil, 3, []uint64{1, 1, 2}, false, 2, 0, 0, 2},
	}
	for _, tt := range tests {
		n := node(1, three, HardState{3, None}, tt.log...)
		m := one(t, n.Step(Input{Msg: &Message{Type: MsgAppend, From: 2, To: 1, Term: tt.term,
			LogIndex: tt.prev, LogTerm: tt.pterm, Entries: tt.ents, Commit: tt.commit}}))
		if got := terms(n); !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s: log %v, want %v", tt.name, got, tt.want)
		}
		if m.Reject != tt.reject || m.MatchIndex != tt.match || m.ConflictTerm != tt.cterm || m.ConflictIndex != tt.cidx {
			t.Errorf("%s: answer %+v", tt.name, m)
		}
		if n.commit != tt.wantCommit {
			t.Errorf("%s: commit %d, want %d", tt.name, n.commit, tt.wantCommit)
		}
	}
}

func TestLeaderSkipsBackATermAtATime(t *testing.T) {
	n := node(1, three, HardState{6, None}, 1, 1, 1, 4, 4, 5, 5, 6, 6, 6)
	lead(t, n, 2)
	tests := []struct{ rejected, cterm, cindex, wantPrev uint64 }{
		{10, 4, 4, 5}, // leader has term 4 up to entry 5: try right after it
		{10, 2, 4, 3}, // leader has no term 2: skip all of it
		{10, 0, 5, 4}, // follower's log ends at entry 4
		{4, 5, 2, 3},  // never move forward on a refusal
	}
	for _, tt := range tests {
		n.peers[1] = progress{next: tt.rejected + 1}
		m := one(t, n.Step(Input{Msg: &Message{Type: MsgAppendResp, From: 2, To: 1, Term: n.term, Reject: true,
			LogIndex: tt.rejected, ConflictTerm: tt.cterm, ConflictIndex: tt.cindex}}))
		if m.LogIndex != tt.wantPrev {
			t.Errorf("%+v: next append follows entry %d", tt, m.LogIndex)
		}
	}
}

// Fig. 8 of the paper: S1 leads term 4 and has spread entry 2 from term 2 to a
// majority. S5 could still win with its entry 2 from term 3, so entry 2 must
// not commit until an entry from term 4 does.
func TestFigure8(t *testing.T) {
	if !currentTermOnly {
		t.Skip("the planted bug is on")
	}
	five := []NodeID{1, 2, 3, 4, 5}
	s1 := node(1, five, HardState{3, None}, 1, 2)
	tickUntil(t, s1, PreCandidate)
	for _, v := range []NodeID{2, 3} {
		s1.Step(Input{Msg: &Message{Type: MsgPreVoteResp, From: v, Term: 4}})
	}
	for _, v := range []NodeID{2, 3} {
		s1.Step(Input{Msg: &Message{Type: MsgVoteResp, From: v, Term: 4}})
	}
	if s1.state != Leader || s1.term != 4 {
		t.Fatalf("setup: %+v", s1.Status())
	}
	ack := func(from NodeID, match uint64) Output {
		return s1.Step(Input{Msg: &Message{Type: MsgAppendResp, From: from, Term: 4, MatchIndex: match}})
	}
	ack(2, 2)
	ack(3, 2)
	if s1.commit != 0 {
		t.Fatalf("committed entry %d from an older term by counting copies", s1.commit)
	}
	ack(2, 3)
	if out := ack(3, 3); s1.commit != 3 || len(out.Committed) != 3 {
		t.Fatalf("commit = %d after a majority stored the term 4 entry", s1.commit)
	}
}

func TestLeaderStepsDownWithoutMajority(t *testing.T) {
	n := node(1, three, HardState{}, 1)
	lead(t, n, 2)
	n.Step(Input{ReadIndex: &ReadReq{ID: 7}})
	var lost []ReadState
	for range 25 {
		lost = append(lost, n.Step(Input{Tick: true}).ReadStates...)
	}
	if n.state == Leader {
		t.Fatal("still leader after two election timeouts of silence")
	}
	if len(lost) != 1 || lost[0] != (ReadState{ID: 7, Lost: true}) {
		t.Fatalf("waiting read got %+v", lost)
	}
}

func TestReadWaitsForItsOwnRound(t *testing.T) {
	n := node(1, three, HardState{}, 1)
	lead(t, n, 2)
	ack := func(match, seq uint64) []ReadState {
		return n.Step(Input{Msg: &Message{Type: MsgAppendResp, From: 2, Term: n.term, MatchIndex: match, ReadSeq: seq}}).ReadStates
	}
	n.Step(Input{ReadIndex: &ReadReq{ID: 1}})
	if n.readSeq != 0 {
		t.Fatal("read started before the leader committed in its own term")
	}
	if got := ack(2, 0); len(got) != 0 || n.readSeq != 1 {
		t.Fatalf("after the first commit: states %v, round %d", got, n.readSeq)
	}
	n.Step(Input{ReadIndex: &ReadReq{ID: 2}}) // arrives during round 1
	if got := ack(2, 1); !reflect.DeepEqual(got, []ReadState{{ID: 1, Index: 2}}) {
		t.Fatalf("round 1 released %+v", got)
	}
	if got := ack(2, 2); !reflect.DeepEqual(got, []ReadState{{ID: 2, Index: 2}}) {
		t.Fatalf("round 2 released %+v", got)
	}
}

func TestSnapshot(t *testing.T) {
	snap := &Snapshot{Index: 3, Term: 2, Data: []byte("s")}
	install := &Message{Type: MsgSnapshot, From: 2, To: 1, Term: 5, Snapshot: snap}
	t.Run("replaces a log that does not contain it", func(t *testing.T) {
		n := node(1, three, HardState{5, None}, 1, 1, 1, 1)
		out := n.Step(Input{Msg: install})
		if !out.Restore || out.Snapshot.Index != 3 || len(n.Log()) != 0 || n.commit != 3 || one(t, out).MatchIndex != 3 {
			t.Fatalf("out %+v, status %+v", out, n.Status())
		}
	})
	t.Run("keeps a log that does", func(t *testing.T) {
		n := node(1, three, HardState{5, None}, 1, 1, 2, 2)
		out := n.Step(Input{Msg: install})
		if out.Restore || len(out.Committed) != 3 || len(n.Log()) != 4 {
			t.Fatalf("out %+v, status %+v", out, n.Status())
		}
	})
	t.Run("compaction keeps the rest of the log", func(t *testing.T) {
		n := node(1, []NodeID{1}, HardState{})
		tickUntil(t, n, Leader)
		for range 5 {
			n.Step(Input{Propose: []byte("x")})
		}
		out := n.Step(Input{Compact: &Snapshot{Index: 4}})
		if out.Snapshot == nil || out.Snapshot.Term != 1 || out.Restore || len(n.Log()) != 2 || n.Log()[0].Index != 5 {
			t.Fatalf("out %+v, status %+v", out, n.Status())
		}
	})
	t.Run("leader sends it when the log is gone", func(t *testing.T) {
		n := node(1, three, HardState{}, 1)
		lead(t, n, 2)
		n.Step(Input{Msg: &Message{Type: MsgAppendResp, From: 2, Term: 1, MatchIndex: 2}})
		n.Step(Input{Compact: &Snapshot{Index: 2}})
		m := one(t, n.Step(Input{Msg: &Message{Type: MsgAppendResp, From: 3, Term: 1, Reject: true, LogIndex: 1, ConflictIndex: 1}}))
		if m.Type != MsgSnapshot || m.Snapshot.Index != 2 {
			t.Fatalf("sent %+v", m)
		}
	})
}

// The core must stay pure, or runs stop being repeatable.
func TestPurity(t *testing.T) {
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{`"slices"`: true, `"fmt"`: true}
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".go") || strings.HasSuffix(f.Name(), "_test.go") {
			continue
		}
		set := token.NewFileSet()
		file, err := parser.ParseFile(set, f.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range file.Imports {
			if !allowed[imp.Path.Value] {
				t.Errorf("%s imports %s", f.Name(), imp.Path.Value)
			}
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch n.(type) {
			case *ast.GoStmt, *ast.ChanType, *ast.SelectStmt, *ast.MapType:
				t.Errorf("%s: %T is not allowed in the core", set.Position(n.Pos()), n)
			}
			return true
		})
	}
}
