package sim

import (
	"sync"
	"sync/atomic"
)

// RunMany plays count seeds from first on several cores and returns the summed
// stats and the runs that failed. Each run stays in one goroutine.
func RunMany(first, count uint64, workers int) (total Stats, failed []Result) {
	var next atomic.Uint64
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			var sum Stats
			var bad []Result
			for {
				i := next.Add(1) - 1
				if i >= count {
					break
				}
				r := Run(first+i, nil)
				sum.Add(r.Stats)
				if r.Violation != nil {
					bad = append(bad, r)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			total.Add(sum)
			failed = append(failed, bad...)
		})
	}
	wg.Wait()
	return total, failed
}
