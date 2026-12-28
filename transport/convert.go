// Package transport carries raft messages between servers over gRPC. Messages
// may be lost, late or out of order; raft copes with all of that.
package transport

import (
	pb "github.com/ManasN10/quorum/proto/raftpb"
	"github.com/ManasN10/quorum/raft"
)

func voteReq(m raft.Message) *pb.VoteReq {
	return &pb.VoteReq{From: uint64(m.From), To: uint64(m.To), Term: m.Term,
		LastIndex: m.LogIndex, LastTerm: m.LogTerm, PreVote: m.Type == raft.MsgPreVote}
}

func fromVoteReq(r *pb.VoteReq) *raft.Message {
	m := &raft.Message{Type: raft.MsgVote, From: raft.NodeID(r.From), To: raft.NodeID(r.To), Term: r.Term,
		LogIndex: r.LastIndex, LogTerm: r.LastTerm}
	if r.PreVote {
		m.Type = raft.MsgPreVote
	}
	return m
}

func appendReq(m raft.Message) *pb.AppendReq {
	r := &pb.AppendReq{From: uint64(m.From), To: uint64(m.To), Term: m.Term, PrevIndex: m.LogIndex,
		PrevTerm: m.LogTerm, Commit: m.Commit, ReadSeq: m.ReadSeq, Entries: make([]*pb.Entry, len(m.Entries))}
	for i, e := range m.Entries {
		r.Entries[i] = &pb.Entry{Index: e.Index, Term: e.Term, Data: e.Data}
	}
	return r
}

func fromAppendReq(r *pb.AppendReq) *raft.Message {
	m := &raft.Message{Type: raft.MsgAppend, From: raft.NodeID(r.From), To: raft.NodeID(r.To), Term: r.Term,
		LogIndex: r.PrevIndex, LogTerm: r.PrevTerm, Commit: r.Commit, ReadSeq: r.ReadSeq}
	for _, e := range r.Entries {
		m.Entries = append(m.Entries, raft.Entry{Index: e.Index, Term: e.Term, Data: e.Data})
	}
	return m
}

func appendResp(m *raft.Message) *pb.AppendResp {
	return &pb.AppendResp{Term: m.Term, Reject: m.Reject, MatchIndex: m.MatchIndex,
		ConflictTerm: m.ConflictTerm, ConflictIndex: m.ConflictIndex, ReadSeq: m.ReadSeq}
}
