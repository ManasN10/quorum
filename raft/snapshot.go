package raft

import "slices"

// compact drops the log up to a snapshot that the state machine just took.
func (n *Node) compact(s *Snapshot) {
	if s.Index <= n.log.snap.Index || s.Index > n.handed {
		return
	}
	term, _ := n.log.term(s.Index)
	snap := Snapshot{Index: s.Index, Term: term, Data: s.Data}
	n.log.ents = slices.Clone(n.log.ents[s.Index-n.log.snap.Index:])
	n.log.snap = snap
	n.out.Snapshot = &snap
}

// onSnapshot is Fig. 13, InstallSnapshot. The transport has already put the
// chunks together, so this sees the whole snapshot at once.
func (n *Node) onSnapshot(m *Message) {
	n.followLeader(m)
	s := *m.Snapshot
	resp := Message{Type: MsgAppendResp, To: m.From, LogIndex: s.Index, ReadSeq: m.ReadSeq}
	if s.Index <= n.commit {
		// Nothing new. Everything committed here is in the leader's log too.
		resp.MatchIndex = n.commit
		n.send(resp)
		return
	}
	resp.MatchIndex = s.Index
	n.send(resp)
	if t, ok := n.log.term(s.Index); ok && t == s.Term {
		// Step 6: the log already holds the snapshot's last entry, so by log
		// matching it holds all of it. Committing is enough.
		n.commit = s.Index
		return
	}
	n.log = raftLog{snap: s} // step 7
	n.commit, n.handed = s.Index, s.Index
	n.out.Snapshot = &s
	n.out.Restore = true
}
