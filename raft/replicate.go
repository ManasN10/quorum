package raft

import "slices"

func (n *Node) propose(data []byte) {
	if n.state != Leader {
		return
	}
	e := n.appendEntry(data)
	n.out.ProposedIndex, n.out.ProposedTerm = e.Index, e.Term
	n.advanceCommit() // a cluster of one commits at once
	for i := range n.peers {
		// While an append is unanswered, new entries wait and go together in
		// the next one. That batches by itself when the load is high.
		if i != n.self && !n.peers[i].inflight {
			n.sendAppend(i)
		}
	}
}

// broadcast sends every follower what it is missing, or an empty heartbeat.
func (n *Node) broadcast() {
	for i := range n.peers {
		if i != n.self {
			n.sendAppend(i)
		}
	}
}

func (n *Node) sendAppend(i int) {
	p := &n.peers[i]
	m := Message{Type: MsgAppend, To: n.cfg.Peers[i], Commit: n.commit, ReadSeq: n.readSeq}
	prevTerm, ok := n.log.term(p.next - 1)
	switch {
	case ok:
		m.LogIndex, m.LogTerm = p.next-1, prevTerm
		if !p.inflight {
			m.Entries = n.log.slice(p.next, min(n.log.lastIndex(), p.next-1+uint64(n.cfg.MaxEntries)))
			if len(m.Entries) > 0 {
				p.inflight = true
				p.sentTo = m.LogIndex + uint64(len(m.Entries))
			}
		}
	case p.snapWait == 0:
		// What the follower needs is gone from the log (section 7).
		snap := n.log.snap
		m.Type, m.Snapshot = MsgSnapshot, &snap
		p.snapWait = n.cfg.ElectionTicks
	default:
		// A snapshot is on its way. Keep the follower from calling an election.
		m.LogIndex, m.LogTerm = n.log.snap.Index, n.log.snap.Term
	}
	n.send(m)
}

// onAppend is Fig. 2, AppendEntries, receiver steps 2 to 5.
func (n *Node) onAppend(m *Message) {
	n.followLeader(m)
	resp := Message{Type: MsgAppendResp, To: m.From, LogIndex: m.LogIndex, ReadSeq: m.ReadSeq}

	prev, ents := m.LogIndex, m.Entries
	if prev < n.log.snap.Index {
		// The snapshot already covers the start of this message. Everything in
		// a snapshot is committed, so it is known to match.
		skip := min(n.log.snap.Index-prev, uint64(len(ents)))
		ents = ents[skip:]
		prev = n.log.snap.Index
	} else if t, ok := n.log.term(prev); !ok || t != m.LogTerm {
		resp.Reject = true
		resp.ConflictTerm, resp.ConflictIndex = n.conflict(prev)
		n.send(resp)
		return
	}
	n.storeEntries(ents)

	match := prev + uint64(len(ents))
	if m.Commit > n.commit {
		n.commit = max(n.commit, min(m.Commit, match)) // step 5
	}
	resp.MatchIndex = match
	n.send(resp)
}

// storeEntries is steps 3 and 4. Entries already present stay, so an old or
// repeated message can never shorten the log.
func (n *Node) storeEntries(ents []Entry) {
	for i, e := range ents {
		t, ok := n.log.term(e.Index)
		if ok && t == e.Term {
			continue
		}
		if ok {
			if e.Index <= n.commit {
				panic("raft: asked to overwrite a committed entry")
			}
			n.log.truncateFrom(e.Index)
		}
		n.log.ents = append(n.log.ents, ents[i:]...)
		n.out.Entries = slices.Clone(ents[i:])
		return
	}
}

// conflict tells the leader where to look next: the first index of the term
// that got in the way, or the end of the log (end of section 5.3).
func (n *Node) conflict(prev uint64) (term, index uint64) {
	t, ok := n.log.term(prev)
	if !ok {
		return 0, n.log.lastIndex() + 1
	}
	i := prev
	for i > n.log.snap.Index+1 {
		if before, _ := n.log.term(i - 1); before != t {
			break
		}
		i--
	}
	return t, i
}

func (n *Node) followLeader(m *Message) {
	if n.state == Leader {
		panic("raft: two leaders in one term")
	}
	n.becomeFollower(m.Term, m.From)
	n.resetTimer()
}

func (n *Node) onAppendResp(m *Message) {
	if n.state != Leader {
		return
	}
	i := n.peerIndex(m.From)
	p := &n.peers[i]
	p.active = true
	if m.ReadSeq > p.readSeq { // any answer in this term confirms leadership
		p.readSeq = m.ReadSeq
		n.advanceReads()
	}
	if m.Reject {
		if m.LogIndex <= p.match || p.snapWait > 0 {
			return // an old answer, or a snapshot will fix it
		}
		next := m.ConflictIndex
		if m.ConflictTerm != 0 {
			if last := n.lastOfTerm(m.ConflictTerm); last != 0 {
				next = last + 1
			}
		}
		p.next = max(p.match+1, min(next, m.LogIndex))
		p.inflight = false
		n.sendAppend(i)
		return
	}
	if m.MatchIndex >= p.sentTo {
		p.inflight = false
	}
	if m.MatchIndex > p.match {
		p.match = m.MatchIndex
		p.snapWait = 0
		n.advanceCommit()
	}
	p.next = max(p.next, p.match+1)
	if !p.inflight && p.next <= n.log.lastIndex() {
		n.sendAppend(i)
	}
}

// lastOfTerm finds the leader's last entry with the given term, or 0.
func (n *Node) lastOfTerm(term uint64) uint64 {
	for i := len(n.log.ents) - 1; i >= 0 && n.log.ents[i].Term >= term; i-- {
		if n.log.ents[i].Term == term {
			return n.log.ents[i].Index
		}
	}
	return 0
}

// advanceCommit is the last rule for leaders in Fig. 2: commit the highest
// entry that a majority stores, but only if it is from the current term.
// Older entries commit along with it (section 5.4.2 and Fig. 8).
func (n *Node) advanceCommit() {
	matches := make([]uint64, len(n.peers))
	for i := range n.peers {
		matches[i] = n.peers[i].match
	}
	slices.Sort(matches)
	idx := matches[len(matches)-n.quorum()]
	if idx <= n.commit {
		return
	}
	if t, _ := n.log.term(idx); t != n.term && currentTermOnly {
		return
	}
	n.commit = idx
	n.startWaitingReads()
}
