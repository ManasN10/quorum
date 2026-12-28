package transport

import (
	"context"
	"fmt"
	"time"

	pb "github.com/ManasN10/quorum/proto/raftpb"
	"github.com/ManasN10/quorum/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	callTimeout     = 500 * time.Millisecond
	snapshotTimeout = 10 * time.Second
	chunkSize       = 256 << 10
	// maxOpen is how many calls to one peer may be waiting. More are dropped:
	// raft sends again, and a queue of old messages helps nobody.
	maxOpen = 32
)

// DialOptions are used for every connection in this project. Reconnecting is
// quick, because a server that restarts should be back within an election.
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 20 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 300 * time.Millisecond},
			MinConnectTimeout: 500 * time.Millisecond,
		}),
	}
}

type peer struct {
	conn *grpc.ClientConn
	rpc  pb.RaftClient
	open chan struct{}
}

// Client sends messages to the other servers. Answers go to deliver.
type Client struct {
	ctx     context.Context
	peers   map[raft.NodeID]*peer
	deliver func(*raft.Message)
}

// NewClient prepares connections to every address but the server's own.
func NewClient(ctx context.Context, self raft.NodeID, addrs map[raft.NodeID]string, deliver func(*raft.Message)) (*Client, error) {
	c := &Client{ctx: ctx, peers: map[raft.NodeID]*peer{}, deliver: deliver}
	for id, addr := range addrs {
		if id == self {
			continue
		}
		conn, err := grpc.NewClient(addr, DialOptions()...)
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("peer %d at %s: %w", id, addr, err)
		}
		c.peers[id] = &peer{conn, pb.NewRaftClient(conn), make(chan struct{}, maxOpen)}
	}
	return c, nil
}

// Close drops all connections.
func (c *Client) Close() {
	for _, p := range c.peers {
		p.conn.Close()
	}
}

// Send starts a request and returns at once. The answer, if one comes, is
// delivered later. Errors are dropped, like lost messages.
func (c *Client) Send(m raft.Message) {
	p := c.peers[m.To]
	select {
	case p.open <- struct{}{}:
	default:
		return
	}
	go func() {
		defer func() { <-p.open }()
		if resp, err := p.call(c.ctx, m); err == nil {
			resp.From, resp.To = m.To, m.From
			c.deliver(resp)
		}
	}()
}

func (p *peer) call(ctx context.Context, m raft.Message) (*raft.Message, error) {
	timeout := callTimeout
	if m.Type == raft.MsgSnapshot {
		timeout = snapshotTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	switch m.Type {
	case raft.MsgPreVote, raft.MsgVote:
		r, err := p.rpc.RequestVote(ctx, voteReq(m))
		if err != nil {
			return nil, err
		}
		return &raft.Message{Type: m.Type + 1, Term: r.Term, Reject: r.Reject}, nil
	case raft.MsgAppend:
		r, err := p.rpc.AppendEntries(ctx, appendReq(m))
		if err != nil {
			return nil, err
		}
		return &raft.Message{Type: raft.MsgAppendResp, Term: r.Term, LogIndex: m.LogIndex, Reject: r.Reject,
			MatchIndex: r.MatchIndex, ConflictTerm: r.ConflictTerm, ConflictIndex: r.ConflictIndex, ReadSeq: r.ReadSeq}, nil
	case raft.MsgSnapshot:
		return p.sendSnapshot(ctx, m)
	}
	return nil, fmt.Errorf("transport: %s is not a request", m.Type)
}

func (p *peer) sendSnapshot(ctx context.Context, m raft.Message) (*raft.Message, error) {
	stream, err := p.rpc.InstallSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	data := m.Snapshot.Data
	chunk := &pb.SnapChunk{From: uint64(m.From), To: uint64(m.To), Term: m.Term, Index: m.Snapshot.Index,
		IndexTerm: m.Snapshot.Term, ReadSeq: m.ReadSeq, Size: uint64(len(data))}
	for {
		n := min(chunkSize, len(data))
		chunk.Data, data = data[:n], data[n:]
		if err := stream.Send(chunk); err != nil {
			return nil, err
		}
		if len(data) == 0 {
			break
		}
		chunk = &pb.SnapChunk{}
	}
	r, err := stream.CloseAndRecv()
	if err != nil {
		return nil, err
	}
	return &raft.Message{Type: raft.MsgAppendResp, Term: r.Term, LogIndex: m.Snapshot.Index, Reject: r.Reject,
		MatchIndex: r.MatchIndex, ReadSeq: r.ReadSeq}, nil
}
