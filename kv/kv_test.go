package kv

import (
	"bytes"
	"reflect"
	"testing"
)

func TestCommandEncoding(t *testing.T) {
	c := Command{Op: OpCAS, Client: "a", Seq: 300, Key: "k", Value: "", Expect: "x\x00y", Absent: true}
	b := c.Encode()
	if got, err := DecodeCommand(b); err != nil || got != c {
		t.Fatalf("got %+v, %v", got, err)
	}
	for i := range b {
		if _, err := DecodeCommand(b[:i]); err == nil {
			t.Fatalf("no error for the first %d of %d bytes", i, len(b))
		}
	}
	if _, err := DecodeCommand(append(b, 0)); err == nil {
		t.Fatal("no error for trailing bytes")
	}
}

func TestStateMachine(t *testing.T) {
	sm := NewStateMachine()
	put := func(seq uint64, v string) Command {
		return Command{Op: OpPut, Client: "a", Seq: seq, Key: "k", Value: v}
	}
	cas := func(seq uint64, expect, v string) Command {
		return Command{Op: OpCAS, Client: "b", Seq: seq, Key: "k", Value: v, Expect: expect}
	}
	steps := []struct {
		name string
		cmd  Command
		res  Result
		out  Outcome
		now  string
	}{
		{"swap needs the key", cas(1, "", "z"), Result{}, Executed, ""},
		{"put", put(1, "x"), Result{OK: true}, Executed, "x"},
		{"put replaces", put(2, "y"), Result{OK: true, Found: true, Value: "x"}, Executed, "y"},
		{"retry gets the first answer", put(2, "y"), Result{OK: true, Found: true, Value: "x"}, Repeated, "y"},
		{"late copy of an old request", put(1, "x"), Result{}, Outdated, "y"},
		{"swap that does not match", cas(2, "x", "z"), Result{Found: true, Value: "y"}, Executed, "y"},
		{"swap that matches", cas(3, "y", "z"), Result{OK: true, Found: true, Value: "y"}, Executed, "z"},
		{"its retry does not fail", cas(3, "y", "z"), Result{OK: true, Found: true, Value: "y"}, Repeated, "z"},
	}
	for _, s := range steps {
		res, out := sm.Apply(s.cmd)
		if res != s.res || out != s.out || sm.Get("k").Value != s.now {
			t.Fatalf("%s: got %+v %v, key %q", s.name, res, out, sm.Get("k").Value)
		}
	}

	snap := sm.Snapshot()
	other := NewStateMachine()
	if err := other.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(sm, other) || !bytes.Equal(snap, other.Snapshot()) {
		t.Fatal("restored state differs")
	}
	if _, out := other.Apply(cas(3, "y", "z")); out != Repeated {
		t.Fatal("the snapshot forgot the sessions")
	}
	if err := other.Restore(snap[:len(snap)-1]); err == nil || !reflect.DeepEqual(sm.data, other.data) {
		t.Fatal("a damaged snapshot must be refused and change nothing")
	}
}
