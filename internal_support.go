package batch

import (
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"time"
)

// protect runs f and turns a panic in it into an error matching ErrPanic. The
// stack is taken inside the deferred call, while the panicking frames are still
// on it, because the panic value alone rarely says where the bug is.
func protect(f func()) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("%w: %v\n%s", ErrPanic, v, debug.Stack())
		}
	}()
	f()
	return nil
}

// gate is a broadcast that late waiters cannot miss: take the channel first,
// then check the condition, then wait. A signal between the check and the wait
// still wakes the waiter, because the channel it holds is the one that closes.
type gate struct {
	mu sync.Mutex
	ch chan struct{}
}

func newGate() *gate { return &gate{ch: make(chan struct{})} }

func (g *gate) wait() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ch
}

func (g *gate) signal() {
	g.mu.Lock()
	close(g.ch)
	g.ch = make(chan struct{})
	g.mu.Unlock()
}

// ackTracker turns out-of-order batch completions into a low-water mark: the
// highest LSN below which every record has been handled.
//
// Storing the last completed LSN instead would silently skip an earlier batch
// that is still in flight when a crash happens, which is the classic way to
// lose data in a pipeline that looks like it works.
type ackTracker struct {
	mu   sync.Mutex
	low  uint64
	done map[uint64]acked // firstLSN -> range completed ahead of the mark
}

// acked is a completed range waiting for the mark to reach it, together with
// the capacity it will give back when it does.
type acked struct {
	last  uint64
	count int64
	bytes int64
}

func newAckTracker(low uint64) *ackTracker {
	return &ackTracker{low: low, done: make(map[uint64]acked)}
}

// ack records that every LSN in [first, last] is handled, carrying the capacity
// those records hold. It returns the resulting low-water mark and the capacity
// the mark's advance has freed: nothing while the range waits behind an earlier
// one, and the whole run at once when the earlier one finally lands.
func (a *ackTracker) ack(first, last uint64, count, bytes int64) (mark uint64, freedCount, freedBytes int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if first != a.low+1 {
		a.done[first] = acked{last: last, count: count, bytes: bytes}
		return a.low, 0, 0
	}
	a.low = last
	freedCount, freedBytes = count, bytes
	for {
		next, ok := a.done[a.low+1]
		if !ok {
			return a.low, freedCount, freedBytes
		}
		delete(a.done, a.low+1)
		a.low = next.last
		freedCount += next.count
		freedBytes += next.bytes
	}
}

func (a *ackTracker) mark() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.low
}

// ageTracker approximates how long the oldest unflushed record has been
// waiting. It keeps an ordered queue of (lsn, time) marks, each meaning "every
// record up to lsn was accepted no later than time". Marks are coalesced so the
// queue stays small; the coarsening only ever overstates an age, and only for
// records behind the head — the head, which is what OldestAge reports, keeps
// the resolution it was recorded with.
//
// A single transition-based timestamp is not enough here: it measures time
// since the backlog was last empty, so under sustained load it grows without
// bound and BlockThenDropOldest would shed fresh records immediately.
type ageTracker struct {
	mu    sync.Mutex
	marks []ageMark

	// trimmed is the highest acknowledged LSN. A record is durable, and so
	// deliverable, before its writer gets round to noting it, so a mark can
	// arrive after the delivery that should have removed it. Remembering what
	// has been trimmed is what stops such a mark from lingering as a backlog
	// that is not there.
	trimmed uint64
}

type ageMark struct {
	lsn uint64 // highest LSN this mark covers
	at  int64  // unix nanos; no covered record was accepted before this
}

const (
	ageGranularity = int64(100 * time.Millisecond)
	ageMaxMarks    = 512
)

// note records that every LSN up to lsn was accepted by now.
func (a *ageTracker) note(lsn uint64, now int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if lsn <= a.trimmed {
		return // already delivered while this writer was on its way here
	}
	if n := len(a.marks); n > 0 {
		if lsn <= a.marks[n-1].lsn {
			return
		}
		if now-a.marks[n-1].at < ageGranularity {
			// Extend the newest mark. Its older timestamp can only overstate
			// the age of the absorbed records, and by less than the granularity.
			a.marks[n-1].lsn = lsn
			return
		}
	}
	if len(a.marks) >= ageMaxMarks {
		// Halve the resolution by merging adjacent pairs, keeping each pair's
		// earlier timestamp so no age is ever understated.
		k := 0
		for i := 0; i < len(a.marks); i += 2 {
			m := a.marks[i]
			if i+1 < len(a.marks) {
				m.lsn = a.marks[i+1].lsn
			}
			a.marks[k] = m
			k++
		}
		a.marks = a.marks[:k]
	}
	a.marks = append(a.marks, ageMark{lsn: lsn, at: now})
}

// trim drops marks wholly covered by the low-water mark.
func (a *ageTracker) trim(mark uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.trimmed = max(a.trimmed, mark)
	i := 0
	for i < len(a.marks) && a.marks[i].lsn <= mark {
		i++
	}
	if i > 0 {
		a.marks = append(a.marks[:0], a.marks[i:]...)
	}
}

// oldest returns the age of the oldest record not yet acknowledged, zero when
// nothing is pending.
func (a *ageTracker) oldest(now int64) time.Duration {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.marks) == 0 {
		return 0
	}
	return max(time.Duration(now-a.marks[0].at), 0)
}

// Backoff describes the delay between flush attempts.
type Backoff struct {
	Initial time.Duration // delay before the second attempt; default 100ms
	Max     time.Duration // ceiling; default 30s
	Factor  float64       // multiplier per attempt; default 2
	Jitter  float64       // fraction of the delay to randomise; 0 turns it off
}

func (b Backoff) withDefaults() Backoff {
	if b.Initial <= 0 {
		b.Initial = 100 * time.Millisecond
		if b.Max > 0 && b.Initial > b.Max {
			b.Initial = b.Max
		}
	}
	if b.Max <= 0 {
		b.Max = max(30*time.Second, b.Initial)
	}
	if b.Factor <= 1 {
		b.Factor = 2
	}
	// Zero is a real choice here, not an unset field: it makes retries land at
	// predictable times. Only out-of-range values are corrected.
	b.Jitter = min(max(b.Jitter, 0), 1)
	return b
}

// delay returns how long to wait before the given attempt (1 = the first retry).
func (b Backoff) delay(attempt int) time.Duration {
	d := min(float64(b.Initial), float64(b.Max))
	for range attempt - 1 {
		d *= b.Factor
		if d >= float64(b.Max) {
			d = float64(b.Max)
			break
		}
	}
	if b.Jitter > 0 {
		// Spread retries so a fleet recovering from one outage does not
		// stampede the sink in lockstep.
		d *= 1 - b.Jitter + 2*b.Jitter*rand.Float64()
	}
	return time.Duration(d)
}
