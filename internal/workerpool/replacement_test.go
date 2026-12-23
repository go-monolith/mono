package workerpool_test

import (
	"context"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/go-monolith/mono/internal/workerpool"
)

// TestSubmit_ReplacementWorker fills a pool before its workers had a chance to
// run, so that a second goroutine is started for a place. Every job must still
// run exactly once, on at most maxWorkers at a time (and in order with one
// worker), and the pool must end up idle. With one processor the workers
// cannot run before the submitting goroutine blocks (short of a preemption,
// which only makes a round less interesting).
func TestSubmit_ReplacementWorker(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	for _, size := range []struct{ workers, pending int }{{1, 1}, {1, 8}, {3, 8}} {
		for range 200 {
			p := workerpool.New(size.workers, size.pending)
			var mu sync.Mutex
			var running int
			var got, want []int
			for i := range size.workers + size.pending {
				want = append(want, i)
				if err := p.Submit(func() {
					mu.Lock()
					running++
					if running > size.workers {
						t.Errorf("%+v: %d jobs ran at once", size, running)
					}
					got = append(got, i)
					mu.Unlock()
					runtime.Gosched() // let another goroutine in, if there is one
					mu.Lock()
					running--
					mu.Unlock()
				}, false); err != nil {
					t.Fatalf("%+v: Submit %d: %v", size, i, err)
				}
			}
			if err := p.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			if size.workers > 1 {
				slices.Sort(got)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%+v: jobs run: %v, want %v", size, got, want)
			}
			if active, pending := p.Stats(); active != 0 || pending != 0 {
				t.Fatalf("%+v: Stats after Close = %d, %d; want 0, 0", size, active, pending)
			}
		}
	}
}
