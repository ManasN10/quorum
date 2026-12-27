package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"io"
)

// Trace folds every event of a run into one hash. Two runs with the same hash
// did the same things at the same times in the same order. With a writer it
// also prints each event as a line.
type Trace struct {
	h      hash.Hash
	w      io.Writer
	buf    []byte
	Events uint64
}

// NewTrace returns a trace. w may be nil.
func NewTrace(w io.Writer) *Trace { return &Trace{h: sha256.New(), w: w} }

// Event records one thing that happened.
func (t *Trace) Event(at Time, kind string, args ...uint64) {
	t.Events++
	b := binary.LittleEndian.AppendUint64(t.buf[:0], uint64(at))
	b = append(b, byte(len(kind)))
	b = append(b, kind...)
	b = append(b, byte(len(args)))
	for _, a := range args {
		b = binary.LittleEndian.AppendUint64(b, a)
	}
	t.h.Write(b)
	t.buf = b
	if t.w != nil {
		fmt.Fprintf(t.w, "%10.3fms %-12s", float64(at)/1000, kind)
		for _, a := range args {
			fmt.Fprintf(t.w, " %d", a)
		}
		fmt.Fprintln(t.w)
	}
}

// Notef prints a line that explains the trace. It is not part of the hash.
func (t *Trace) Notef(format string, args ...any) {
	if t.w != nil {
		fmt.Fprintf(t.w, "             # "+format+"\n", args...)
	}
}

// Sum is the hash of everything recorded so far.
func (t *Trace) Sum() string { return hex.EncodeToString(t.h.Sum(nil)) }
