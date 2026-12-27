// Package chaos breaks a real cluster on purpose while clients use it, records
// what the clients saw, and checks that no answer was impossible.
package chaos

import "github.com/ManasN10/quorum/kv"

// Record is one client request, from the moment it was sent to the moment the
// client knew the answer.
type Record struct {
	Client  int        `json:"c"`
	Cmd     kv.Command `json:"cmd"`
	Call    int64      `json:"t0"`
	Return  int64      `json:"t1"`
	Unknown bool       `json:"unknown,omitempty"` // no answer came: it may or may not have happened
	Result  kv.Result  `json:"res"`
}
