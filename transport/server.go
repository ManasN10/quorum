package transport

import (
	"context"
	"io"
	"slices"

	pb "github.com/ManasN10/quorum/proto/raftpb"
	"github.com/ManasN10/quorum/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const maxSnapshot = 1 << 30

// Handler gives a request to raft and waits for the answer, which must already
// be backed by a disk sync.
type Handler func(context.Context, *raft.Message) (*raft.Message, error)

// Server receives messages from the other servers.
type Server struct {
	pb.UnimplementedRaftServer
	Self   raft.NodeID
	Peers  []raft.NodeID // who may send
	Handle Handler
}

func (s *Server) ask(ctx context.Context, m *raft.Message) (*raft.Message, error) {
	if m.To != s.Self {
		return nil, status.Errorf(codes.InvalidArgument, "this is server %d, not %d", s.Self, m.To)
	}
	if !slices.Contains(s.Peers, m.From) {
		return nil, status.Errorf(codes.PermissionDenied, "server %d is not in this cluster", m.From)
	}
	return s.Handle(ctx, m)
}

// RequestVote handles votes and pre-votes.
func (s *Server) RequestVote(ctx context.Context, r *pb.VoteReq) (*pb.VoteResp, error) {
	m, err := s.ask(ctx, fromVoteReq(r))
	if err != nil {
		return nil, err
	}
	return &pb.VoteResp{Term: m.Term, Reject: m.Reject}, nil
}

// AppendEntries handles new entries and heartbeats.
func (s *Server) AppendEntries(ctx context.Context, r *pb.AppendReq) (*pb.AppendResp, error) {
	m, err := s.ask(ctx, fromAppendReq(r))
	if err != nil {
		return nil, err
	}
	return appendResp(m), nil
}

// InstallSnapshot puts the chunks together and hands them on as one message.
func (s *Server) InstallSnapshot(stream pb.Raft_InstallSnapshotServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if first.Size > maxSnapshot {
		return status.Error(codes.ResourceExhausted, "snapshot too large")
	}
	data := append([]byte(nil), first.Data...)
	for {
		c, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if data = append(data, c.Data...); uint64(len(data)) > first.Size {
			break
		}
	}
	if uint64(len(data)) != first.Size {
		return status.Errorf(codes.DataLoss, "got %d of %d snapshot bytes", len(data), first.Size)
	}
	m, err := s.ask(stream.Context(), &raft.Message{Type: raft.MsgSnapshot, From: raft.NodeID(first.From),
		To: raft.NodeID(first.To), Term: first.Term, ReadSeq: first.ReadSeq,
		Snapshot: &raft.Snapshot{Index: first.Index, Term: first.IndexTerm, Data: data}})
	if err != nil {
		return err
	}
	return stream.SendAndClose(&pb.SnapResp{Term: m.Term, Reject: m.Reject, MatchIndex: m.MatchIndex, ReadSeq: m.ReadSeq})
}
