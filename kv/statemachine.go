// Package kv is a key-value store on top of the raft package. The state
// machine, sessions and Replica are pure and deterministic; Server and Client
// add the disk and the network.
package kv

import (
	"encoding/binary"
	"errors"
	"maps"
	"slices"
)

// Op is what a client asks for.
type Op uint8

// Reads never enter the log, so only writes have an encoding.
const (
	OpGet Op = iota + 1
	OpPut
	OpCAS
)

// Command is one client request. Client and Seq name it: a retry repeats them.
type Command struct {
	Op     Op
	Client string
	Seq    uint64
	Key    string
	Value  string // new value for a put or compare-and-swap
	Expect string // compare-and-swap only: the value that must be there
	Absent bool   // compare-and-swap only: the key must not exist instead
}

// Result is what the state machine answers.
type Result struct {
	OK    bool   // the write happened; false when a compare-and-swap did not match
	Found bool   // the key existed before the request
	Value string // its value before the request
}

var errCorrupt = errors.New("kv: corrupt encoding")

type encoder []byte

func (e *encoder) num(v uint64) { *e = binary.AppendUvarint(*e, v) }
func (e *encoder) str(s string) { e.num(uint64(len(s))); *e = append(*e, s...) }
func (e *encoder) flag(b bool) {
	if b {
		*e = append(*e, 1)
	} else {
		*e = append(*e, 0)
	}
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) num() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.b, d.err = nil, errCorrupt
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) str() string {
	n := d.num()
	if n > uint64(len(d.b)) {
		d.b, d.err = nil, errCorrupt
		return ""
	}
	s := string(d.b[:n])
	d.b = d.b[n:]
	return s
}

func (d *decoder) flag() bool { return d.num() == 1 }

// Encode turns a write into bytes for the log.
func (c Command) Encode() []byte {
	var e encoder
	e.num(uint64(c.Op))
	e.str(c.Client)
	e.num(c.Seq)
	e.str(c.Key)
	e.str(c.Value)
	e.str(c.Expect)
	e.flag(c.Absent)
	return e
}

// DecodeCommand reverses Encode.
func DecodeCommand(b []byte) (Command, error) {
	d := decoder{b: b}
	c := Command{Op: Op(d.num()), Client: d.str(), Seq: d.num(),
		Key: d.str(), Value: d.str(), Expect: d.str(), Absent: d.flag()}
	if d.err == nil && len(d.b) != 0 {
		d.err = errCorrupt
	}
	return c, d.err
}

// StateMachine is the replicated data. Servers that apply the same log hold
// the same state, byte for byte.
type StateMachine struct {
	data     map[string]string
	sessions sessions
}

// NewStateMachine returns an empty store.
func NewStateMachine() *StateMachine {
	return &StateMachine{data: map[string]string{}, sessions: sessions{}}
}

// Outcome says how Apply treated a command.
type Outcome uint8

// A command is executed at most once, however often it is in the log.
const (
	Executed Outcome = iota
	Repeated         // already executed; the saved result is returned
	Outdated         // the client has moved on to a later request
)

// Apply runs one committed write.
func (s *StateMachine) Apply(c Command) (Result, Outcome) {
	if r, o := s.sessions.lookup(c.Client, c.Seq); o != Executed {
		return r, o
	}
	old, found := s.data[c.Key]
	r := Result{Found: found, Value: old}
	switch c.Op {
	case OpPut:
		r.OK = true
	case OpCAS:
		r.OK = found == !c.Absent && (c.Absent || old == c.Expect)
	}
	if r.OK {
		s.data[c.Key] = c.Value
	}
	s.sessions[c.Client] = session{c.Seq, r}
	return r, Executed
}

// Get reads a key.
func (s *StateMachine) Get(key string) Result {
	v, ok := s.data[key]
	return Result{OK: true, Found: ok, Value: v}
}

// Snapshot encodes the data and the sessions in sorted order, so that equal
// states give equal bytes.
func (s *StateMachine) Snapshot() []byte {
	var e encoder
	e.num(uint64(len(s.data)))
	for _, k := range slices.Sorted(maps.Keys(s.data)) {
		e.str(k)
		e.str(s.data[k])
	}
	s.sessions.encode(&e)
	return e
}

// Restore replaces the state with a snapshot.
func (s *StateMachine) Restore(b []byte) error {
	d := decoder{b: b}
	data := map[string]string{}
	for n := d.num(); n > 0 && d.err == nil; n-- {
		k := d.str()
		data[k] = d.str()
	}
	ss := decodeSessions(&d)
	if d.err != nil {
		return d.err
	}
	s.data, s.sessions = data, ss
	return nil
}
