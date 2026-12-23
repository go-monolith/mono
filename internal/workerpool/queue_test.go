package workerpool

import "testing"

// TestJobQueue_KeepsOrder pushes and pops in uneven steps, so that the ring
// wraps around and grows while wrapped, and checks the order of every job.
func TestJobQueue_KeepsOrder(t *testing.T) {
	var q jobQueue
	var got int
	pushed, popped := 0, 0
	push := func(n int) {
		for range n {
			id := pushed
			q.push(func() { got = id })
			pushed++
		}
	}
	pop := func(n int) {
		for range n {
			q.pop()()
			if got != popped {
				t.Fatalf("popped job %d, want %d", got, popped)
			}
			popped++
		}
	}
	for round := range 200 {
		push(round%13 + 3)
		pop(min(round%11+1, q.len()))
		if q.len() != pushed-popped {
			t.Fatalf("len = %d, want %d", q.len(), pushed-popped)
		}
	}
	pop(q.len())
	if pushed != popped {
		t.Fatalf("pushed %d, popped %d", pushed, popped)
	}
}

func TestJobQueue_ReleasesJobsAndLargeBuffers(t *testing.T) {
	var q jobQueue
	job := func() {}
	for range 5 {
		q.push(job)
	}
	for q.len() > 0 {
		q.pop()
	}
	if len(q.buf) == 0 {
		t.Fatal("a small buffer was not kept for reuse")
	}
	for i, j := range q.buf {
		if j != nil {
			t.Fatalf("slot %d still references its job", i)
		}
	}
	for range maxRetainedJobs + 1 {
		q.push(job)
	}
	for q.len() > 0 {
		q.pop()
	}
	if q.buf != nil {
		t.Fatalf("an empty queue keeps a buffer of %d jobs", len(q.buf))
	}
}
