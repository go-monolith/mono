package workerpool

// maxRetainedJobs is the largest backing array an empty jobQueue keeps (2 KB).
// A larger one, left by a burst, is released.
const maxRetainedJobs = 256

// jobQueue is a FIFO queue of jobs in a ring buffer. Unlike a slice that is
// appended to and re-sliced from the front, it does not allocate a new backing
// array over and over while jobs pass through it. The zero value is an empty
// queue. It is not safe for concurrent use; Pool guards it with its mutex.
type jobQueue struct {
	buf   []Job // its length is zero or a power of two
	head  int   // index of the oldest job
	count int
}

func (q *jobQueue) len() int { return q.count }

// push adds job at the end.
func (q *jobQueue) push(job Job) {
	if q.count == len(q.buf) {
		grown := make([]Job, max(8, 2*len(q.buf)))
		n := copy(grown, q.buf[q.head:])
		copy(grown[n:], q.buf[:q.head])
		q.buf, q.head = grown, 0
	}
	q.buf[(q.head+q.count)&(len(q.buf)-1)] = job
	q.count++
}

// pop removes and returns the oldest job. The queue must not be empty.
func (q *jobQueue) pop() Job {
	job := q.buf[q.head]
	q.buf[q.head] = nil // release the reference held by the backing array
	q.head = (q.head + 1) & (len(q.buf) - 1)
	q.count--
	if q.count == 0 && len(q.buf) > maxRetainedJobs {
		q.buf, q.head = nil, 0
	}
	return job
}
