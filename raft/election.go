package raft

// preCampaign asks whether an election could be won before starting one
// (dissertation, section 9.6). It changes no durable state, so a server that
// comes back from a partition does not push the others into a new term.
func (n *Node) preCampaign() {
	n.state = PreCandidate
	n.leader = None
	n.resetTimer()
	if n.countVote(n.self, granted) {
		n.campaign()
		return
	}
	n.askForVotes(MsgPreVote, n.term+1)
}

// campaign starts a real election (Fig. 2, candidates).
func (n *Node) campaign() {
	n.state = Candidate
	n.term++
	n.vote = n.cfg.ID
	n.resetTimer()
	if n.countVote(n.self, granted) {
		n.becomeLeader()
		return
	}
	n.askForVotes(MsgVote, n.term)
}

func (n *Node) askForVotes(t MsgType, term uint64) {
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			n.send(Message{Type: t, To: p, Term: term,
				LogIndex: n.log.lastIndex(), LogTerm: n.log.lastTerm()})
		}
	}
}

// countVote records one answer and reports whether a majority has said yes.
// A server's own vote is always the first of a round, so it clears the rest.
func (n *Node) countVote(from int, v vote) bool {
	if from == n.self {
		clear(n.votes)
	}
	n.votes[from] = v
	yes := 0
	for _, v := range n.votes {
		if v == granted {
			yes++
		}
	}
	return yes >= n.quorum()
}

func (n *Node) onPreVote(m *Message) {
	// Refuse while a leader is alive: this server heard from one within the
	// shortest election timeout, or is one.
	alive := n.state == Leader || (n.leader != None && n.elapsed < n.cfg.ElectionTicks)
	if m.Term > n.term && !alive && n.log.upToDate(m.LogIndex, m.LogTerm) {
		n.send(Message{Type: MsgPreVoteResp, To: m.From, Term: m.Term})
		return
	}
	n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
}

func (n *Node) onPreVoteResp(m *Message) {
	if n.state != PreCandidate || m.Reject || m.Term != n.term+1 {
		return
	}
	if n.countVote(n.peerIndex(m.From), granted) {
		n.campaign()
	}
}

// onVote is Fig. 2, RequestVote 2: one vote per term, first come first served,
// and only for a candidate whose log is at least as up to date.
func (n *Node) onVote(m *Message) {
	free := n.vote == None || n.vote == m.From
	if !free || !n.log.upToDate(m.LogIndex, m.LogTerm) {
		n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		return
	}
	n.vote = m.From
	n.resetTimer()
	n.send(Message{Type: MsgVoteResp, To: m.From})
}

func (n *Node) onVoteResp(m *Message) {
	if n.state != Candidate {
		return
	}
	v := granted
	if m.Reject {
		v = refused
	}
	if n.countVote(n.peerIndex(m.From), v) {
		n.becomeLeader()
	}
}

func (n *Node) becomeFollower(term uint64, leader NodeID) {
	if n.state == Leader {
		n.failReads()
		n.resetTimer()
	}
	if term > n.term {
		n.term = term
		n.vote = None
	}
	n.state = Follower
	n.leader = leader
}

func (n *Node) becomeLeader() {
	n.state = Leader
	n.leader = n.cfg.ID
	n.hbElapsed, n.checkElapsed = 0, 0
	n.readSeq, n.readOpen, n.reads = 0, false, nil
	for i := range n.peers {
		n.peers[i] = progress{next: n.log.lastIndex() + 1, active: true}
	}
	// An empty entry from this term (section 8). Until it commits, the leader
	// cannot know which older entries are committed, so it serves no reads.
	n.termStart = n.appendEntry(nil).Index
	n.advanceCommit()
	n.broadcast()
}

func (n *Node) leaderTick() {
	n.checkElapsed++
	if n.checkElapsed >= n.cfg.ElectionTicks {
		// Step down when a majority has gone quiet for a whole election
		// timeout (dissertation, section 6.2), so clients look elsewhere.
		n.checkElapsed = 0
		alive := 1
		for i := range n.peers {
			if i != n.self && n.peers[i].active {
				alive++
			}
			n.peers[i].active = false
		}
		if alive < n.quorum() {
			n.becomeFollower(n.term, None)
			return
		}
	}
	for i := range n.peers {
		if n.peers[i].snapWait > 0 {
			n.peers[i].snapWait--
		}
	}
	n.hbElapsed++
	if n.hbElapsed >= n.cfg.HeartbeatTicks {
		n.hbElapsed = 0
		for i := range n.peers {
			n.peers[i].inflight = false // unanswered for a heartbeat: send again
		}
		n.broadcast()
	}
}
