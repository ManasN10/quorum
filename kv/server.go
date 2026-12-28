package kv

import (
	"context"
	"errors"
	"time"

	pb "github.com/ManasN10/quorum/proto/kvpb"
	"github.com/ManasN10/quorum/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Store is the durable part of a server. The storage package is one.
type Store interface {
	Save(raft.Output) error
	Sync() error
}

// maxBatch is how many waiting inputs share one disk sync.
const maxBatch = 256

// ServerConfig is what a Server needs from outside.
type ServerConfig struct {
	Replica *Replica
	Store   Store
	Tick    time.Duration
	Send    func(raft.Message) // must not block
	Metrics *Metrics           // may be nil
}

// Server runs one Replica. All state belongs to the goroutine in Run; the
// gRPC handlers only put inputs in its queue and wait for answers.
type Server struct {
	pb.UnimplementedKVServer
	cfg     ServerConfig
	inbox   chan input
	done    chan struct{} // closed when Run returns
	waiting map[uint64]waiter
	token   uint64
}

type input struct {
	msg    *raft.Message
	answer chan<- *raft.Message // for requests from other servers

	cmd    *Command
	reply  chan<- Reply
	status chan<- *pb.StatusResp
}

type waiter struct {
	reply chan<- Reply
	since time.Time
}

// NewServer returns a server that does nothing until Run.
func NewServer(cfg ServerConfig) *Server {
	return &Server{cfg: cfg, inbox: make(chan input, 4*maxBatch), done: make(chan struct{}), waiting: map[uint64]waiter{}}
}

// Run handles inputs until ctx ends or the disk fails.
func (s *Server) Run(ctx context.Context) error {
	defer close(s.done)
	ticker := time.NewTicker(s.cfg.Tick)
	defer ticker.Stop()
	batch := make([]input, 0, maxBatch)
	for {
		batch = batch[:0]
		tick := false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			tick = true
		case in := <-s.inbox:
			batch = append(batch, in)
		}
		for more := true; more && len(batch) < maxBatch; {
			select {
			case in := <-s.inbox:
				batch = append(batch, in)
			default:
				more = false
			}
		}
		if err := s.handle(tick, batch); err != nil {
			return err
		}
	}
}

// handle is the one place where order matters: step everything, save, sync,
// and only then let anyone outside know.
func (s *Server) handle(tick bool, batch []input) error {
	type done struct {
		out    raft.Output
		answer chan<- *raft.Message
	}
	outs := make([]done, 0, len(batch)+1)
	rep := s.cfg.Replica
	if tick {
		outs = append(outs, done{out: rep.Tick()})
	}
	for _, in := range batch {
		switch {
		case in.msg != nil:
			outs = append(outs, done{rep.Receive(in.msg), in.answer})
		case in.cmd != nil:
			s.token++
			s.waiting[s.token] = waiter{in.reply, time.Now()}
			outs = append(outs, done{out: rep.Submit(s.token, *in.cmd)})
		}
	}
	for _, d := range outs {
		if err := s.cfg.Store.Save(d.out); err != nil {
			return err
		}
	}
	start := time.Now()
	if err := s.cfg.Store.Sync(); err != nil {
		return err
	}
	s.cfg.Metrics.synced(time.Since(start))

	for _, d := range outs {
		for i := range d.out.Messages {
			if m := &d.out.Messages[i]; m.Type.IsResponse() {
				d.answer <- m
			} else {
				s.cfg.Send(*m)
			}
		}
	}
	for _, d := range outs {
		for _, r := range rep.Apply(d.out) {
			w := s.waiting[r.Token]
			delete(s.waiting, r.Token)
			w.reply <- r
			s.cfg.Metrics.replied(r.Status, time.Since(w.since))
		}
	}
	if out, ok := rep.Compact(); ok {
		if err := errors.Join(s.cfg.Store.Save(out), s.cfg.Store.Sync()); err != nil {
			return err
		}
	}
	st := rep.Raft.Status()
	s.cfg.Metrics.state(st, rep.Applied())
	for _, in := range batch {
		if in.status != nil {
			in.status <- &pb.StatusResp{Id: uint64(st.ID), State: st.State.String(), Term: st.Term, Leader: uint64(st.Leader),
				Commit: st.Commit, Applied: rep.Applied(), LastIndex: st.LastIndex, SnapshotIndex: st.SnapIndex,
				SnapshotsInstalled: rep.Installed}
		}
	}
	return nil
}

func (s *Server) put(ctx context.Context, in input) error {
	select {
	case s.inbox <- in:
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-s.done:
		return status.Error(codes.Unavailable, "server stopped")
	}
}

func wait[T any](ctx context.Context, s *Server, c <-chan T) (v T, err error) {
	select {
	case v = <-c:
		return v, nil
	case <-ctx.Done():
		return v, status.FromContextError(ctx.Err()).Err()
	case <-s.done:
		return v, status.Error(codes.Unavailable, "server stopped")
	}
}

// HandleRaft gives raft a request from another server and waits for its answer.
func (s *Server) HandleRaft(ctx context.Context, m *raft.Message) (*raft.Message, error) {
	c := make(chan *raft.Message, 1)
	if err := s.put(ctx, input{msg: m, answer: c}); err != nil {
		return nil, err
	}
	return wait(ctx, s, c)
}

// Deliver gives raft an answer to one of its own requests.
func (s *Server) Deliver(m *raft.Message) { _ = s.put(context.Background(), input{msg: m}) }

func (s *Server) do(ctx context.Context, c Command) (Reply, error) {
	if c.Key == "" {
		return Reply{}, status.Error(codes.InvalidArgument, "key is empty")
	}
	if c.Op != OpGet && (c.Client == "" || c.Seq == 0) {
		return Reply{}, status.Error(codes.InvalidArgument, "a write needs a client id and a sequence number from 1")
	}
	ch := make(chan Reply, 1)
	if err := s.put(ctx, input{cmd: &c, reply: ch}); err != nil {
		return Reply{}, err
	}
	return wait(ctx, s, ch)
}

// Get reads a key.
func (s *Server) Get(ctx context.Context, r *pb.GetReq) (*pb.GetResp, error) {
	a, err := s.do(ctx, Command{Op: OpGet, Key: r.Key})
	if err != nil {
		return nil, err
	}
	return &pb.GetResp{Code: pb.Code(a.Status), Leader: uint64(a.Leader), Found: a.Result.Found, Value: a.Result.Value}, nil
}

// Put writes a key.
func (s *Server) Put(ctx context.Context, r *pb.PutReq) (*pb.PutResp, error) {
	a, err := s.do(ctx, Command{Op: OpPut, Client: r.Id.GetClientId(), Seq: r.Id.GetSeq(), Key: r.Key, Value: r.Value})
	if err != nil {
		return nil, err
	}
	return &pb.PutResp{Code: pb.Code(a.Status), Leader: uint64(a.Leader), HadValue: a.Result.Found, OldValue: a.Result.Value}, nil
}

// CompareAndSwap writes a key if it holds what the client expects.
func (s *Server) CompareAndSwap(ctx context.Context, r *pb.CasReq) (*pb.CasResp, error) {
	a, err := s.do(ctx, Command{Op: OpCAS, Client: r.Id.GetClientId(), Seq: r.Id.GetSeq(), Key: r.Key,
		Value: r.Value, Expect: r.Expect, Absent: r.ExpectAbsent})
	if err != nil {
		return nil, err
	}
	return &pb.CasResp{Code: pb.Code(a.Status), Leader: uint64(a.Leader), Swapped: a.Result.OK,
		HadValue: a.Result.Found, OldValue: a.Result.Value}, nil
}

// Status describes the server. Any server answers this one.
func (s *Server) Status(ctx context.Context, _ *pb.StatusReq) (*pb.StatusResp, error) {
	c := make(chan *pb.StatusResp, 1)
	if err := s.put(ctx, input{status: c}); err != nil {
		return nil, err
	}
	return wait(ctx, s, c)
}
