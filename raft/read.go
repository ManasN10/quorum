package raft

// Linearizable reads without writing to the log (dissertation, section 6.4):
// note the commit index, prove leadership with one round of heartbeats, then
// let the caller wait for that index to be applied. No clocks are involved.

type pendingRead struct {
	id    uint64
	index uint64
	seq   uint64 // the round that will confirm it; 0 while the term has no commit
}

func (n *Node) readIndex(id uint64) {
	if n.state != Leader {
		n.out.ReadStates = append(n.out.ReadStates, ReadState{ID: id, Lost: true})
		return
	}
	n.reads = append(n.reads, pendingRead{id: id})
	n.startWaitingReads()
}

// startWaitingReads gives reads their index once the leader has committed an
// entry of its own term. Before that its commit index may be out of date.
func (n *Node) startWaitingReads() {
	if n.commit < n.termStart {
		return
	}
	started := false
	for i := range n.reads {
		r := &n.reads[i]
		if r.seq != 0 {
			continue
		}
		// The round that is out already began before this read, so it proves
		// nothing about it. Join the next one.
		r.index, r.seq = n.commit, n.readSeq+1
		started = true
	}
	if started && !n.readOpen {
		n.openRound()
	}
	n.advanceReads()
}

func (n *Node) openRound() {
	n.readSeq++
	n.readOpen = true
	n.broadcast()
}

// advanceReads releases reads whose round a majority has answered.
func (n *Node) advanceReads() {
	for n.readOpen {
		yes := 1
		for i := range n.peers {
			if i != n.self && n.peers[i].readSeq >= n.readSeq {
				yes++
			}
		}
		if yes < n.quorum() {
			return
		}
		n.readOpen = false
		waiting := n.reads[:0]
		more := false
		for _, r := range n.reads {
			if r.seq != 0 && r.seq <= n.readSeq {
				n.out.ReadStates = append(n.out.ReadStates, ReadState{ID: r.id, Index: r.index})
				continue
			}
			more = more || r.seq != 0
			waiting = append(waiting, r)
		}
		n.reads = waiting
		if more {
			n.openRound()
		}
	}
}

func (n *Node) failReads() {
	for _, r := range n.reads {
		n.out.ReadStates = append(n.out.ReadStates, ReadState{ID: r.id, Lost: true})
	}
	n.reads = nil
	n.readOpen = false
}
