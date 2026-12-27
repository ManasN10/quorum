package chaos

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/ManasN10/quorum/kv"
	"github.com/anishathalye/porcupine"
)

// register is what one key holds.
type register struct {
	value string
	found bool
}

type output struct {
	kv.Result
	unknown bool
}

// model says what a single correct server would do with one key.
var model = porcupine.Model{
	Init: func() any { return register{} },
	Step: func(state, input, out any) (bool, any) {
		s, c, o := state.(register), input.(kv.Command), out.(output)
		sees := o.unknown || (o.Found == s.found && o.Value == s.value)
		switch c.Op {
		case kv.OpGet:
			return sees, s
		case kv.OpPut:
			return sees, register{c.Value, true}
		default:
			match := s.found == !c.Absent && (c.Absent || s.value == c.Expect)
			if !o.unknown && o.OK != match {
				return false, s
			}
			if match {
				return sees, register{c.Value, true}
			}
			return sees, s
		}
	},
	Equal: func(a, b any) bool { return a.(register) == b.(register) },
	DescribeOperation: func(input, out any) string {
		c, o := input.(kv.Command), out.(output)
		name := [...]string{"", "get", "put", "cas"}[c.Op]
		if o.unknown {
			return fmt.Sprintf("%s(%s) -> ?", name, c.Value)
		}
		return fmt.Sprintf("%s(%s) -> %v %q", name, c.Value, o.OK, o.Value)
	},
}

// Verdict is the result of a check.
type Verdict struct {
	Result  porcupine.CheckResult // Ok, Illegal, or Unknown if time ran out
	Keys    int
	Ops     int
	Unknown int    // requests whose fate the client never learned
	BadKey  string // the key that failed or ran out of time
	Info    porcupine.LinearizationInfo
}

// Check looks for a legal order of the whole history. Keys are independent, so
// each is checked by itself. A request with no answer stays open to the end of
// the history. Unanswered reads say nothing and are left out.
func Check(history []Record, perKey time.Duration) Verdict {
	v := Verdict{Result: porcupine.Ok}
	byKey := map[string][]porcupine.Operation{}
	for _, r := range history {
		v.Ops++
		op := porcupine.Operation{ClientId: r.Client, Input: r.Cmd, Call: r.Call,
			Output: output{r.Result, r.Unknown}, Return: r.Return}
		if r.Unknown {
			v.Unknown++
			if r.Cmd.Op == kv.OpGet {
				continue
			}
			op.Return = math.MaxInt64
		}
		byKey[r.Cmd.Key] = append(byKey[r.Cmd.Key], op)
	}
	v.Keys = len(byKey)
	for _, k := range slices.Sorted(maps.Keys(byKey)) {
		res := porcupine.CheckOperationsTimeout(model, byKey[k], perKey)
		if res == porcupine.Ok {
			continue
		}
		if v.Result != porcupine.Illegal {
			v.Result, v.BadKey = res, k
		}
		if res == porcupine.Illegal {
			_, v.Info = porcupine.CheckOperationsVerbose(model, byKey[k], perKey)
			return v
		}
	}
	return v
}

// Visualize writes an HTML picture of a failed check.
func (v Verdict) Visualize(path string) error { return porcupine.VisualizePath(model, v.Info, path) }
