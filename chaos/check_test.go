package chaos

import (
	"testing"
	"time"

	"github.com/ManasN10/quorum/kv"
	"github.com/anishathalye/porcupine"
)

func rec(client int, op kv.Op, value string, t0, t1 int64, ok, found bool, saw string) Record {
	return Record{Client: client, Cmd: kv.Command{Op: op, Key: "k", Value: value},
		Call: t0, Return: t1, Result: kv.Result{OK: ok, Found: found, Value: saw}}
}

func TestCheckKnowsRightFromWrong(t *testing.T) {
	put := rec(1, kv.OpPut, "a", 0, 10, true, false, "")
	put2 := rec(1, kv.OpPut, "b", 20, 30, true, true, "a")
	lost := Record{Client: 3, Cmd: kv.Command{Op: kv.OpPut, Key: "k", Value: "z"}, Call: 5, Unknown: true}
	cas := func(expect string, ok bool) Record {
		r := rec(2, kv.OpCAS, "c", 40, 50, ok, true, "b")
		r.Cmd.Expect = expect
		return r
	}
	tests := []struct {
		name string
		h    []Record
		want porcupine.CheckResult
	}{
		{"fresh read", []Record{put, put2, rec(2, kv.OpGet, "", 40, 50, true, true, "b")}, porcupine.Ok},
		{"stale read", []Record{put, put2, rec(2, kv.OpGet, "", 40, 50, true, true, "a")}, porcupine.Illegal},
		{"old value during the write is fine", []Record{put, put2, rec(2, kv.OpGet, "", 25, 50, true, true, "a")}, porcupine.Ok},
		{"write from nowhere", []Record{put, rec(2, kv.OpGet, "", 40, 50, true, true, "x")}, porcupine.Illegal},
		{"lost write shows up late", []Record{put, lost, rec(2, kv.OpGet, "", 40, 50, true, true, "z")}, porcupine.Ok},
		{"lost write never shows up", []Record{put, lost, rec(2, kv.OpGet, "", 40, 50, true, true, "a")}, porcupine.Ok},
		{"lost write flickers", []Record{put, lost, rec(2, kv.OpGet, "", 40, 50, true, true, "z"),
			rec(2, kv.OpGet, "", 60, 70, true, true, "a")}, porcupine.Illegal},
		{"swap matches", []Record{put, put2, cas("b", true)}, porcupine.Ok},
		{"swap should have matched", []Record{put, put2, cas("b", false)}, porcupine.Illegal},
		{"swap applied twice", []Record{put, put2, cas("b", true), rec(2, kv.OpCAS, "c", 60, 70, false, true, "b")}, porcupine.Illegal},
	}
	for _, tt := range tests {
		if got := Check(tt.h, time.Second); got.Result != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got.Result, tt.want)
		}
	}
}
