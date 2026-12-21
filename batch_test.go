package batch

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elqsar/better-batch/internal/wal"
)

type stringCodec struct{}

func (stringCodec) Encode(dst []byte, v string) ([]byte, error) { return append(dst, v...), nil }
func (stringCodec) Decode(src []byte) (string, error)           { return string(src), nil }

// recorder is a Sink that remembers what it was given and can be told to fail.
type recorder struct {
	mu       sync.Mutex
	batches  []Batch[string]
	records  []string
	attempts []time.Time  // when each Flush call arrived
	failures atomic.Int64 // fail this many more flushes
	failAll  atomic.Bool
	delay    atomic.Int64 // nanoseconds to sleep in Flush

	// failWith replaces errSink when set, so a test can drive the retry
	// classification without needing a second Sink implementation.
	failWith atomic.Pointer[error]
}

var errSink = errors.New("sink is down")

func (r *recorder) Flush(ctx context.Context, b Batch[string]) error {
	r.mu.Lock()
	r.attempts = append(r.attempts, time.Now())
	r.mu.Unlock()
	if d := r.delay.Load(); d > 0 {
		select {
		case <-time.After(time.Duration(d)):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if r.failAll.Load() || r.failures.Add(-1) >= 0 {
		if e := r.failWith.Load(); e != nil {
			return *e
		}
		return errSink
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches = append(r.batches, b)
	r.records = append(r.records, b.Records...)
	return nil
}

// fail makes every later Flush return err.
func (r *recorder) fail(err error) {
	r.failWith.Store(&err)
	r.failAll.Store(true)
}

// calls reports how many times Flush has been called.
func (r *recorder) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.attempts)
}

// gaps reports the interval between consecutive Flush calls.
func (r *recorder) gaps() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []time.Duration
	for i := 1; i < len(r.attempts); i++ {
		out = append(out, r.attempts[i].Sub(r.attempts[i-1]))
	}
	return out
}

func (r *recorder) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.records)
}

func fast(extra ...Option) []Option {
	return append([]Option{
		WithSync(SyncNever, 0),
		WithFlush(50, 1<<20, 5*time.Millisecond),
		WithCheckpointInterval(5 * time.Millisecond),
	}, extra...)
}

func openBuf(t *testing.T, dir string, sink Sink[string], opts ...Option) *Buffer[string] {
	t.Helper()
	b, err := Open[string](dir, sink, stringCodec{}, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return b
}

func closeBuf(t *testing.T, b *Buffer[string]) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestWriteReachesSink(t *testing.T) {
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast()...)
	ctx := context.Background()

	want := make([]string, 200)
	for i := range want {
		want[i] = fmt.Sprintf("event-%03d", i)
		if err := b.Write(ctx, want[i]); err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	closeBuf(t, b)

	if got := sink.seen(); !slices.Equal(got, want) {
		t.Fatalf("sink saw %d records, want %d (first mismatch matters more than the count)", len(got), len(want))
	}
}

func TestBatchesRespectRecordLimit(t *testing.T) {
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast(WithFlush(10, 0, time.Hour))...)
	ctx := context.Background()

	for i := range 100 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	closeBuf(t, b)

	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.batches) != 10 {
		t.Fatalf("got %d batches, want 10 batches of 10", len(sink.batches))
	}
	for i, batch := range sink.batches {
		if batch.Len() != 10 {
			t.Fatalf("batch %d holds %d records, want 10", i, batch.Len())
		}
	}
}

func TestFlushIntervalDispatchesPartialBatch(t *testing.T) {
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast(WithFlush(1000, 1<<20, 20*time.Millisecond))...)
	defer closeBuf(t, b)

	if err := b.Write(context.Background(), "lonely"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(sink.seen()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("a single record was never dispatched; the interval trigger did not fire")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRetriesUntilSinkRecovers(t *testing.T) {
	sink := &recorder{}
	sink.failures.Store(5)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Max: 5 * time.Millisecond, Jitter: 0}, 0),
	)...)
	ctx := context.Background()

	for i := range 10 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	closeBuf(t, b)

	if got := len(sink.seen()); got != 10 {
		t.Fatalf("sink kept %d records, want 10", got)
	}
	if s := b.Stats(); s.Retries == 0 {
		t.Fatal("Stats reported no retries even though the sink failed five times")
	}
}

func TestBatchIDIsStableAcrossRetries(t *testing.T) {
	var ids []uint64
	var mu sync.Mutex
	fail := 3
	sink := SinkFunc[string](func(_ context.Context, b Batch[string]) error {
		mu.Lock()
		ids = append(ids, b.ID)
		n := len(ids)
		mu.Unlock()
		if n <= fail {
			return errSink
		}
		return nil
	})
	b := openBuf(t, t.TempDir(), sink, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 0),
	)...)
	ctx := context.Background()
	if err := b.Write(ctx, "once"); err != nil {
		t.Fatal(err)
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatal(err)
	}
	closeBuf(t, b)

	mu.Lock()
	defer mu.Unlock()
	if len(ids) < 2 {
		t.Fatalf("sink was called %d times, want the retries", len(ids))
	}
	for i, id := range ids {
		if id != ids[0] {
			t.Fatalf("attempt %d had ID %d, want %d; an unstable ID makes sink-side dedup impossible", i, id, ids[0])
		}
	}
}

// A sink deduplicating on ID alone breaks when the directory starts over and
// numbers from 1 again. LogID is what tells the two numberings apart, so it
// must hold across retries and restarts and change exactly when IDs restart.
func TestLogIDNamesTheNumbering(t *testing.T) {
	type seen struct {
		log string
		id  uint64
	}
	var mu sync.Mutex
	var got []seen
	fail := 2
	sink := SinkFunc[string](func(_ context.Context, b Batch[string]) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, seen{b.LogID, b.ID})
		if len(got) <= fail {
			return errSink
		}
		return nil
	})
	deliver := func(dir, v string) {
		t.Helper()
		b := openBuf(t, dir, sink, fast(WithRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 0))...)
		if err := b.Write(context.Background(), v); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := b.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		closeBuf(t, b)
	}

	dir := filepath.Join(t.TempDir(), "buf")
	deliver(dir, "a") // two failures, then delivered
	deliver(dir, "b") // a restart: same numbering
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	deliver(dir, "c") // recreated: numbering starts over

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 5 {
		t.Fatalf("sink saw %d batches, want 5: %v", len(got), got)
	}
	first := got[0].log
	if first == "" {
		t.Fatal("batch has no LogID")
	}
	for i, g := range got[:4] {
		if g.log != first {
			t.Fatalf("batch %d had LogID %q, want %q: retries and restarts keep the numbering", i, g.log, first)
		}
	}
	last := got[4]
	if last.id != got[0].id {
		t.Fatalf("recreated directory numbered from %d, want %d; the test relies on IDs repeating", last.id, got[0].id)
	}
	if last.log == first {
		t.Fatalf("recreated directory reused LogID %q, so (LogID, ID) %v names two records", first, last)
	}
}

func TestCheckpointStopsRedelivery(t *testing.T) {
	dir := t.TempDir()
	sink := &recorder{}
	b := openBuf(t, dir, sink, fast()...)
	ctx := context.Background()

	for i := range 20 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	closeBuf(t, b)

	sink2 := &recorder{}
	b2 := openBuf(t, dir, sink2, fast()...)
	if err := b2.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	closeBuf(t, b2)

	if got := sink2.seen(); len(got) != 0 {
		t.Fatalf("reopening redelivered %d already-flushed records: %v", len(got), got)
	}
}

func TestUnflushedRecordsReplayAfterReopen(t *testing.T) {
	dir := t.TempDir()
	down := &recorder{}
	down.failAll.Store(true)

	b := openBuf(t, dir, down, fast(
		WithSync(SyncAlways, 0),
		WithRetry(Backoff{Initial: 10 * time.Millisecond, Jitter: 0}, 0),
	)...)
	ctx := context.Background()
	for i := range 10 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	// Give up on the dead sink and shut down; nothing was acknowledged.
	cctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_ = b.Close(cctx)

	if got := len(down.seen()); got != 0 {
		t.Fatalf("a failing sink somehow kept %d records", got)
	}

	up := &recorder{}
	b2 := openBuf(t, dir, up, fast()...)
	fctx, fcancel := context.WithTimeout(ctx, 5*time.Second)
	defer fcancel()
	if err := b2.Flush(fctx); err != nil {
		t.Fatal(err)
	}
	closeBuf(t, b2)

	if got := len(up.seen()); got != 10 {
		t.Fatalf("replayed %d records after reopen, want all 10", got)
	}
}

func TestRejectPolicyReturnsErrFull(t *testing.T) {
	sink := &recorder{}
	sink.failAll.Store(true)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(5, 0),
		WithOnFull(Reject()),
		WithRetry(Backoff{Initial: time.Second, Jitter: 0}, 0),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx := context.Background()
	var full int
	for i := range 50 {
		err := b.Write(ctx, fmt.Sprintf("e%d", i))
		if errors.Is(err, ErrFull) {
			full++
			continue
		}
		if err != nil {
			t.Fatalf("Write %d: %v", i, err)
		}
	}
	if full == 0 {
		t.Fatal("no write was rejected even though capacity was 5 and the sink was dead")
	}
}

// A policy that waits on its ctx is a reasonable thing to write, and Close waits
// for every writer. The ctx a policy is handed has to end when Close begins, or
// such a policy holds the shutdown past the deadline Close was given.
func TestCloseReleasesAWriterInsideThePolicy(t *testing.T) {
	sink := &recorder{}
	sink.delay.Store(int64(time.Hour)) // holds the one slot until Close cancels it
	entered := make(chan struct{}, 1)
	policy := PolicyFunc(func(ctx context.Context, _ State) Decision {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return DecisionReject
	})
	b := openBuf(t, t.TempDir(), sink, fast(WithCapacity(1, 0), WithOnFull(policy))...)

	if err := b.Write(context.Background(), "fills"); err != nil {
		t.Fatal(err)
	}
	writeErr := make(chan error, 1)
	go func() { writeErr <- b.Write(context.Background(), "parked") }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the second write never reached the policy")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	closed := make(chan struct{})
	go func() { _ = b.Close(ctx); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close is still waiting on a writer parked inside the policy, past its own 1s deadline")
	}
	if err := <-writeErr; !errors.Is(err, ErrClosed) {
		t.Fatalf("parked Write = %v, want ErrClosed", err)
	}
}

func TestBlockPolicyWaitsForCapacity(t *testing.T) {
	sink := &recorder{}
	sink.failAll.Store(true)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(5, 0),
		WithOnFull(Block()),
		WithRetry(Backoff{Initial: 10 * time.Millisecond, Jitter: 0}, 0),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	var blocked error
	for i := range 100 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			blocked = err
			break
		}
	}
	if !errors.Is(blocked, context.DeadlineExceeded) {
		t.Fatalf("Write eventually returned %v, want the caller's deadline; Block must not drop or reject", blocked)
	}

	// Once the sink recovers, the parked capacity is released and writes resume.
	sink.failAll.Store(false)
	wctx, wcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer wcancel()
	if err := b.Write(wctx, "after-recovery"); err != nil {
		t.Fatalf("Write after the sink recovered: %v", err)
	}
}

func TestDropNewestKeepsWritesFast(t *testing.T) {
	sink := &recorder{}
	sink.failAll.Store(true)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(5, 0),
		WithOnFull(DropNewest()),
		WithRetry(Backoff{Initial: time.Second, Jitter: 0}, 0),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx := context.Background()
	for i := range 100 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("DropNewest must never fail a write, got %v", err)
		}
	}
	if s := b.Stats(); s.Dropped == 0 {
		t.Fatal("Stats.Dropped is 0; writes past capacity must be counted, not lost silently")
	}
}

func TestDropOldestMakesRoomAgainstADeadSink(t *testing.T) {
	sink := &recorder{}
	sink.failAll.Store(true)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(20, 0),
		WithOnFull(DropOldest()),
		WithFlush(5, 0, 5*time.Millisecond),
		WithRetry(Backoff{Initial: 5 * time.Millisecond, Max: 10 * time.Millisecond, Jitter: 0}, 0),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range 300 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("write %d against a dead sink with DropOldest: %v", i, err)
		}
	}
	s := b.Stats()
	if s.Dropped == 0 {
		t.Fatal("nothing was dropped; DropOldest never reclaimed capacity")
	}
	if s.PendingRecords > 20 {
		t.Fatalf("backlog is %d records, above the configured capacity of 20", s.PendingRecords)
	}
}

func TestMaxInFlightAllowsConcurrentDelivery(t *testing.T) {
	var concurrent, peak atomic.Int64
	sink := SinkFunc[string](func(context.Context, Batch[string]) error {
		n := concurrent.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		concurrent.Add(-1)
		return nil
	})
	b := openBuf(t, t.TempDir(), sink, fast(
		WithFlush(5, 0, 5*time.Millisecond),
		WithMaxInFlight(4),
	)...)
	ctx := context.Background()
	for i := range 200 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	fctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatal(err)
	}
	closeBuf(t, b)

	if peak.Load() < 2 {
		t.Fatalf("peak concurrency was %d with MaxInFlight=4; batches were delivered serially", peak.Load())
	}
}

func TestDeadLetterCancelledByCloseKeepsRecords(t *testing.T) {
	dir := t.TempDir()
	sink := &recorder{}
	sink.failAll.Store(true)
	var reached atomic.Bool
	// The dead-letter sink honours its context and nothing else, so what ends
	// its call is Close's deadline rather than any verdict on the batch.
	dlq := SinkFunc[string](func(ctx context.Context, _ Batch[string]) error {
		reached.Store(true)
		<-ctx.Done()
		return ctx.Err()
	})
	b := openBuf(t, dir, sink, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 1),
		WithDeadLetter[string](dlq),
	)...)

	ctx := context.Background()
	want := []string{"e0", "e1", "e2"}
	for _, v := range want {
		if err := b.Write(ctx, v); err != nil {
			t.Fatalf("Write %s: %v", v, err)
		}
	}
	waitFor(t, 5*time.Second, reached.Load)

	cctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := b.Close(cctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close against a hung dead-letter sink = %v, want its deadline", err)
	}
	if s := b.Stats(); s.Dropped != 0 || s.DeadLettered != 0 {
		t.Fatalf("Stats reports %d dropped and %d dead-lettered; a cancelled dead-letter call has not disposed of anything", s.Dropped, s.DeadLettered)
	}

	up := &recorder{}
	b2 := openBuf(t, dir, up, fast()...)
	defer closeBuf(t, b2)
	waitFor(t, 5*time.Second, func() bool { return len(up.seen()) == len(want) })
	if got := up.seen(); !slices.Equal(got, want) {
		t.Fatalf("after reopening the sink saw %q, want %q: records neither sink took must replay", got, want)
	}
}

func TestSkippedRecordsHoldCapacityUntilTheMarkMoves(t *testing.T) {
	// The first batch never completes, so the mark cannot move and nothing can
	// be truncated. Everything written after it fails to decode, and a record
	// nobody will deliver is still a record in the log: its capacity has to stay
	// held, or writes carry on for ever behind a checkpoint that never moves.
	sink := SinkFunc[string](func(ctx context.Context, batch Batch[string]) error {
		if batch.ID == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	b, err := Open[string](t.TempDir(), sink, poisonCodec{}, fast(
		WithCapacity(4, 0),
		WithFlush(2, 0, 5*time.Millisecond),
		WithMaxInFlight(2),
		WithOnFull(Reject()),
	)...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx := context.Background()
	accepted, full := 0, false
	for i := range 40 {
		v := "poison"
		if i < 2 {
			v = fmt.Sprintf("e%d", i) // the two that make the batch that sticks
		}
		switch err := b.Write(ctx, v); {
		case err == nil:
			accepted++
		case errors.Is(err, ErrFull):
			full = true
		default:
			t.Fatalf("write %d: %v", i, err)
		}
		time.Sleep(5 * time.Millisecond) // let the flusher read and skip
	}

	s := b.Stats()
	if !full {
		t.Fatalf("all %d writes were admitted against a capacity of 4; records that will not decode still occupy the log", accepted)
	}
	if accepted > 4 {
		t.Fatalf("%d writes were admitted against a capacity of 4: a skipped record holds its capacity until the mark passes it", accepted)
	}
	if s.Dropped == 0 {
		t.Fatal("nothing was dropped, so the undecodable records never reached the skip path this test is about")
	}
	if s.Checkpoint != 0 {
		t.Fatalf("Checkpoint = %d while the first batch is still outstanding, so the test is not measuring what it means to", s.Checkpoint)
	}
}

func TestDropOldestDoesNotWaitOutTheBackoff(t *testing.T) {
	sink := &recorder{}
	sink.failAll.Store(true)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(20, 0),
		WithOnFull(DropOldest()),
		WithFlush(5, 0, 5*time.Millisecond),
		// Far longer than this test: the capacity held by the batch in flight
		// has to come back because the floor reached it, not because its retry
		// timer happened to fire.
		WithRetry(Backoff{Initial: time.Minute, Max: time.Minute, Jitter: 0}, 0),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range 200 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("write %d against a dead sink with DropOldest: %v; the floor must cut the backoff short", i, err)
		}
	}
	if s := b.Stats(); s.Dropped == 0 {
		t.Fatal("nothing was dropped; DropOldest never reclaimed capacity")
	}
}

func TestDeadLetterAfterMaxAttempts(t *testing.T) {
	sink := &recorder{}
	sink.failAll.Store(true)
	dlq := &recorder{}

	b := openBuf(t, t.TempDir(), sink, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 3),
		WithDeadLetter[string](dlq),
	)...)
	ctx := context.Background()
	for i := range 5 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: a batch that exhausts its retries must still advance the checkpoint: %v", err)
	}
	closeBuf(t, b)

	if got := len(dlq.seen()); got != 5 {
		t.Fatalf("dead-letter sink got %d records, want 5", got)
	}
	if s := b.Stats(); s.DeadLettered != 5 {
		t.Fatalf("Stats.DeadLettered = %d, want 5", s.DeadLettered)
	}
}

func TestWriteAfterCloseIsRejected(t *testing.T) {
	b := openBuf(t, t.TempDir(), &recorder{}, fast()...)
	closeBuf(t, b)
	if err := b.Write(context.Background(), "late"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Write after Close = %v, want ErrClosed", err)
	}
}

// A writer that had already given up before calling must not have its record
// land anyway. ErrUncertain is for a deadline that passes mid-commit; before
// anything is staged there is nothing uncertain about it.
func TestWriteWithCancelledContextWritesNothing(t *testing.T) {
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast()...)
	defer closeBuf(t, b)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := range 50 {
		err := b.Write(ctx, fmt.Sprintf("abandoned%d", i))
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrUncertain) {
			t.Fatalf("Write with a cancelled ctx = %v, want context.Canceled and not ErrUncertain", err)
		}
	}

	if err := b.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := sink.seen(); len(got) != 0 {
		t.Fatalf("sink saw %v from writes whose context was already cancelled", got)
	}
	if s := b.Stats(); s.Written != 0 || s.PendingRecords != 0 {
		t.Fatalf("Stats.Written = %d, PendingRecords = %d; want 0 and 0", s.Written, s.PendingRecords)
	}
}

// A record whose writer stopped waiting is still staged and still commits. The
// buffer has to finish the accounting the writer walked away from: releasing its
// reservation here would let the flusher release it a second time on delivery
// and drive the backlog counters negative.
func TestCancelledWriteSettlesAsAccepted(t *testing.T) {
	sink := &recorder{}
	// A sync interval far longer than the write's deadline guarantees the round
	// is still in flight when the writer gives up.
	b := openBuf(t, t.TempDir(), sink, fast(WithSync(SyncPeriodic, time.Second))...)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := b.Write(ctx, "staged")
	if !errors.Is(err, ErrUncertain) {
		t.Fatalf("Write cancelled mid-commit = %v, want ErrUncertain", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Write = %v, must still match the context error it was given", err)
	}

	waitFor(t, 5*time.Second, func() bool { return len(sink.seen()) == 1 })
	// The sink records the batch before Flush returns, and the buffer settles
	// its accounting only after that. Close waits for every delivery to finish,
	// so a second release would have happened by the time Stats is read.
	closeBuf(t, b)

	s := b.Stats()
	if s.PendingRecords != 0 || s.PendingBytes != 0 {
		t.Fatalf("Stats pending = %d records / %d bytes after delivery, want 0/0; "+
			"the reservation was released twice", s.PendingRecords, s.PendingBytes)
	}
	if s.Written != 1 || s.Flushed != 1 {
		t.Fatalf("Stats.Written = %d, Flushed = %d; want 1/1, a delivered record must be counted as written",
			s.Written, s.Flushed)
	}
}

// The other half of the same handoff: when the round the writer abandoned turns
// out to fail, the records never existed and their capacity has to come back, or
// the buffer leaks it for good.
func TestCancelledWriteSettlesAsRolledBack(t *testing.T) {
	var failing atomic.Bool
	failing.Store(true)

	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast(
		WithSync(SyncPeriodic, 200*time.Millisecond),
		withWriteFault(enospcAfter(&failing)),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := b.Write(ctx, "doomed"); !errors.Is(err, ErrUncertain) {
		t.Fatalf("Write cancelled mid-commit = %v, want ErrUncertain", err)
	}

	waitFor(t, 5*time.Second, func() bool { return b.Stats().PendingRecords == 0 })

	s := b.Stats()
	if s.PendingBytes != 0 {
		t.Fatalf("Stats.PendingBytes = %d after a rolled-back commit, want 0", s.PendingBytes)
	}
	if s.Written != 0 {
		t.Fatalf("Stats.Written = %d, want 0; a rolled-back record was never written", s.Written)
	}
	if got := len(sink.seen()); got != 0 {
		t.Fatalf("sink saw %d records from a commit that never landed", got)
	}
}

// Close has to wait for a settler that is still resolving, both so the record
// reaches the sink and so the writers WaitGroup is never left with an Add racing
// its Wait.
func TestCloseWaitsForAnUnsettledWrite(t *testing.T) {
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast(WithSync(SyncPeriodic, 200*time.Millisecond))...)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := b.Write(ctx, "unsettled"); !errors.Is(err, ErrUncertain) {
		t.Fatalf("Write cancelled mid-commit = %v, want ErrUncertain", err)
	}
	// No waiting: Close arrives while the commit round is still in flight.
	closeBuf(t, b)

	if got := sink.seen(); len(got) != 1 || got[0] != "unsettled" {
		t.Fatalf("sink saw %v, want [unsettled]; Close must drain a record whose writer walked away", got)
	}
}

// waitFor polls until cond holds, which beats sleeping for a fixed time that is
// either flaky or slow.
func waitFor(t *testing.T, limit time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("condition still false after %s", limit)
}

func TestCloseDrainsEverythingWritten(t *testing.T) {
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast(WithFlush(1000, 0, time.Hour))...)
	ctx := context.Background()
	for i := range 500 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	closeBuf(t, b) // no Flush: Close alone must drain

	if got := len(sink.seen()); got != 500 {
		t.Fatalf("Close drained %d records, want 500", got)
	}
}

func TestConcurrentWritersAllArrive(t *testing.T) {
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast()...)

	const writers, each = 8, 250
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			for i := range each {
				if err := b.WriteBatch(ctx, fmt.Sprintf("w%d-a%d", w, i), fmt.Sprintf("w%d-b%d", w, i)); err != nil {
					t.Errorf("writer %d: %v", w, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	closeBuf(t, b)

	seen := sink.seen()
	if len(seen) != writers*each*2 {
		t.Fatalf("sink got %d records, want %d", len(seen), writers*each*2)
	}
	uniq := make(map[string]bool, len(seen))
	for _, s := range seen {
		if uniq[s] {
			t.Fatalf("record %q was delivered twice with no crash to justify it", s)
		}
		uniq[s] = true
	}
}

func TestCloseCancellationKeepsRecordsForReplay(t *testing.T) {
	dir := t.TempDir()
	var started atomic.Bool
	// A sink that honours its context and never returns on its own: what ends
	// the delivery is Close's deadline, which is the shutdown talking and not
	// the sink's verdict on the batch.
	stuck := SinkFunc[string](func(ctx context.Context, _ Batch[string]) error {
		started.Store(true)
		<-ctx.Done()
		return ctx.Err()
	})
	b := openBuf(t, dir, stuck, fast(
		// One attempt, so the cancelled flush lands straight on the branch that
		// decides retries are exhausted.
		WithRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 1),
	)...)

	ctx := context.Background()
	want := []string{"e0", "e1", "e2"}
	for _, v := range want {
		if err := b.Write(ctx, v); err != nil {
			t.Fatalf("Write %s: %v", v, err)
		}
	}
	waitFor(t, 5*time.Second, started.Load)

	cctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := b.Close(cctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close against a stuck sink = %v, want its deadline", err)
	}
	if s := b.Stats(); s.Dropped != 0 {
		t.Fatalf("Stats.Dropped = %d after a shutdown deadline; cancelling a delivery is not the sink exhausting its retries", s.Dropped)
	}

	sink := &recorder{}
	b2 := openBuf(t, dir, sink, fast()...)
	defer closeBuf(t, b2)
	waitFor(t, 5*time.Second, func() bool { return len(sink.seen()) == len(want) })
	if got := sink.seen(); !slices.Equal(got, want) {
		t.Fatalf("after reopening the sink saw %q, want %q: unacknowledged records must replay", got, want)
	}
}

func TestBlockThenDropOldestGivesUpAfterGrace(t *testing.T) {
	sink := &recorder{}
	sink.failAll.Store(true)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(5, 0),
		WithOnFull(BlockThenDropOldest(100*time.Millisecond)),
		// Retries never end and never succeed, so an acknowledgement never
		// releases anything: the only thing that can free a blocked writer is
		// the policy being asked again once the backlog has aged past the grace
		// period, and then shedding the batch it finds in flight.
		WithRetry(Backoff{Initial: 5 * time.Millisecond, Max: 10 * time.Millisecond, Jitter: 0}, 0),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	// Comfortably more than the grace period, so a failure here means the writer
	// was never reconsidered rather than that it was reconsidered too late.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for i := range 50 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("write %d: %v; the grace period passed, so the policy must shed instead of blocking on", i, err)
		}
	}
	if s := b.Stats(); s.Dropped == 0 {
		t.Fatal("nothing was dropped, so the writes cannot have gone through the shedding path they were supposed to")
	}
}

func TestCapacityBoundsRetainedRecords(t *testing.T) {
	// The first batch never completes, so the low-water mark cannot move and
	// the log cannot be truncated. Later batches succeed, and the capacity they
	// hold has to stay held: their records are still on disk behind the stuck
	// one, and releasing them would let writes carry on without bound.
	sink := SinkFunc[string](func(ctx context.Context, batch Batch[string]) error {
		if batch.ID == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(4, 0),
		WithFlush(2, 0, 5*time.Millisecond),
		WithMaxInFlight(2),
		WithOnFull(Reject()),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx := context.Background()
	accepted, full := 0, false
	for i := range 40 {
		switch err := b.Write(ctx, fmt.Sprintf("e%d", i)); {
		case err == nil:
			accepted++
		case errors.Is(err, ErrFull):
			full = true
		default:
			t.Fatalf("write %d: %v", i, err)
		}
		// Let the flusher dispatch and the sink acknowledge, which is what would
		// hand the capacity back too early.
		time.Sleep(5 * time.Millisecond)
	}

	if !full {
		t.Fatalf("all %d writes were admitted against a capacity of 4; acknowledged records still in the log must keep holding it", accepted)
	}
	if accepted > 4 {
		t.Fatalf("%d writes were admitted against a capacity of 4: capacity has to bound what the log retains, not just what the sink has not seen", accepted)
	}
	if s := b.Stats(); s.Checkpoint != 0 {
		t.Fatalf("Checkpoint = %d while the first batch is still outstanding, so the test is not measuring what it means to", s.Checkpoint)
	}
}

func TestAckTrackerLowWaterMark(t *testing.T) {
	a := newAckTracker(0)

	// Capacity is released as the mark passes a range, not as the range is
	// acknowledged: until the mark moves, the records are still in the log.
	if got, count, bytes := a.ack(11, 20, 10, 100); got != 0 || count != 0 || bytes != 0 {
		t.Fatalf("acking a later range gave mark %d and freed %d/%d; it must wait for the gap", got, count, bytes)
	}
	if got, count, bytes := a.ack(21, 30, 10, 100); got != 0 || count != 0 || bytes != 0 {
		t.Fatalf("mark = %d freeing %d/%d, want 0 and nothing freed while [1,10] is outstanding", got, count, bytes)
	}
	if got, count, bytes := a.ack(1, 10, 10, 100); got != 30 || count != 30 || bytes != 300 {
		t.Fatalf("closing the gap gave mark %d freeing %d records/%d bytes, want 30 and 30/300", got, count, bytes)
	}
	if got, count, bytes := a.ack(31, 40, 10, 100); got != 40 || count != 10 || bytes != 100 {
		t.Fatalf("mark = %d freeing %d/%d, want 40 and 10/100", got, count, bytes)
	}
}

func TestFlushForcesPartialBatch(t *testing.T) {
	sink := &recorder{}
	// A partial batch would otherwise wait an hour for the flush interval.
	b := openBuf(t, t.TempDir(), sink, fast(WithFlush(1000, 1<<20, time.Hour))...)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := b.Write(ctx, fmt.Sprintf("r%d", i)); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush did not force the partial batch out: %v", err)
	}
	if got := sink.seen(); len(got) != 3 {
		t.Fatalf("sink saw %d records after Flush, want 3", len(got))
	}
	if err := b.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestRepeatedCloseReturnsFirstError(t *testing.T) {
	sink := &recorder{}
	sink.failAll.Store(true) // nothing ever drains
	b := openBuf(t, t.TempDir(), sink, fast()...)
	if err := b.Write(context.Background(), "stuck"); err != nil {
		t.Fatalf("Write: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	first := b.Close(ctx)
	if first == nil {
		t.Fatal("Close with a failing sink and expired context returned nil")
	}
	if again := b.Close(context.Background()); !errors.Is(again, first) {
		t.Fatalf("second Close = %v, want the first error %v", again, first)
	}
}

func TestOldestAgeReflectsDeliveryProgress(t *testing.T) {
	sink := &recorder{}
	sink.delay.Store(int64(3 * time.Millisecond)) // keep the backlog nonempty
	b := openBuf(t, t.TempDir(), sink, fast()...)
	ctx := context.Background()
	// Closed on every path: a buffer left running writes into the directory
	// while the test framework is removing it.
	defer b.Close(ctx)

	const load = 600 * time.Millisecond
	start := time.Now()
	for time.Since(start) < load {
		if err := b.Write(ctx, "x"); err != nil {
			t.Fatalf("Write: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
	// The backlog was never empty, but records kept flushing, so the oldest
	// pending record is recent. Measuring "time since the backlog was last
	// empty" would report the whole run here.
	if age := b.Stats().OldestAge; age >= load {
		t.Fatalf("OldestAge = %v after %v of continuous load; it is measuring the backlog's lifetime, not the oldest record's", age, load)
	}

	// And once everything is delivered it must read as nothing pending, even
	// though writers and the flusher were racing to note and trim marks.
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if s := b.Stats(); s.PendingRecords == 0 && s.OldestAge != 0 {
		t.Fatalf("OldestAge = %v with an empty backlog: a mark outlived the record it was for", s.OldestAge)
	}
}

func TestAgeTrackerCoalescesAndTrims(t *testing.T) {
	var a ageTracker
	base := time.Now().UnixNano()
	// Far-apart marks: one entry each.
	for i := 1; i <= 4; i++ {
		a.note(uint64(i*10), base+int64(i)*ageGranularity)
	}
	now := base + 10*ageGranularity
	if got, want := a.oldest(now), time.Duration(9*ageGranularity); got != want {
		t.Fatalf("oldest = %v, want %v", got, want)
	}
	a.trim(10)
	if got, want := a.oldest(now), time.Duration(8*ageGranularity); got != want {
		t.Fatalf("oldest after trim(10) = %v, want %v", got, want)
	}
	a.trim(15) // mid-mark: the covering mark must survive
	if got, want := a.oldest(now), time.Duration(8*ageGranularity); got != want {
		t.Fatalf("oldest after trim(15) = %v, want %v", got, want)
	}
	a.trim(40)
	if got := a.oldest(now); got != 0 {
		t.Fatalf("oldest after trimming everything = %v, want 0", got)
	}

	// Overflow compacts instead of growing without bound, and never
	// understates the head's age.
	a = ageTracker{}
	for i := range ageMaxMarks * 3 {
		a.note(uint64(i+1), base+int64(i)*ageGranularity)
	}
	if len(a.marks) > ageMaxMarks {
		t.Fatalf("tracker grew to %d marks, cap is %d", len(a.marks), ageMaxMarks)
	}
	end := base + int64(ageMaxMarks*3)*ageGranularity
	if got, want := a.oldest(end), time.Duration(end-base); got != want {
		t.Fatalf("oldest after compaction = %v, want %v", got, want)
	}
}

// A sink deriving a per-record idempotency key from Batch.ID plus the record's
// index needs every batch to hold consecutive LSNs. A dropped record must
// therefore end the batch instead of leaving a hole in the numbering.
func TestBatchesHoldConsecutiveRecords(t *testing.T) {
	sink := &recorder{}
	// One batch by size: only the undecodable record should split these.
	b, err := Open[string](t.TempDir(), sink, poisonCodec{},
		WithSync(SyncNever, 0),
		WithFlush(100, 1<<20, time.Hour),
		WithCheckpointInterval(5*time.Millisecond))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	for _, rec := range []string{"a", "b", "poison", "c", "d"} {
		if err := b.Write(ctx, rec); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := b.Close(fctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	sink.mu.Lock()
	defer sink.mu.Unlock()
	// LSNs are 1..5 with 3 undecodable, so the deliverable records must arrive
	// as [a b] starting at 1 and [c d] starting at 4.
	want := []struct {
		id      uint64
		records []string
	}{
		{1, []string{"a", "b"}},
		{4, []string{"c", "d"}},
	}
	if len(sink.batches) != len(want) {
		t.Fatalf("sink got %d batches, want %d: a dropped record must end the batch", len(sink.batches), len(want))
	}
	for i, w := range want {
		got := sink.batches[i]
		if got.ID != w.id || !slices.Equal(got.Records, w.records) {
			t.Fatalf("batch %d = {ID:%d %v}, want {ID:%d %v}", i, got.ID, got.Records, w.id, w.records)
		}
	}
}

// The floor names the oldest record still wanted. A batch's acknowledgement
// range starts below its first record whenever LSNs in front of it carried no
// record — dropped ones, or the gap recovery leaves — and a floor raised into
// that stretch must not take the batch with it.
func TestFloorSparesBatchesWhoseRecordsAreAllAboveIt(t *testing.T) {
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast(WithFlush(2, 1<<20, 10*time.Millisecond))...)
	ctx := context.Background()

	// As DropOldest would have left it: LSN 1 is shed, everything from 2 is
	// still wanted. The batch that follows holds LSNs 2 and 3, but its
	// acknowledgement range starts at 1, because somebody has to account for the
	// record that was dropped.
	b.floor.Store(2)
	for _, rec := range []string{"shed", "a", "b"} {
		if err := b.Write(ctx, rec); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}

	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	closeBuf(t, b)

	if got := sink.seen(); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("sink got %v, want [a b]: a batch whose records are all at or above the floor was thrown away with the range in front of it", got)
	}
	if s := b.Stats(); s.Dropped != 1 {
		t.Fatalf("Stats.Dropped = %d, want 1 — only the record below the floor", s.Dropped)
	}
}

func TestAgeTrackerIgnoresMarksForDeliveredRecords(t *testing.T) {
	var a ageTracker
	now := time.Now().UnixNano()
	a.trim(10) // LSNs up to 10 are downstream

	// A writer that was slow to record its mark must not resurrect them.
	a.note(10, now-int64(time.Hour))
	if got := a.oldest(now); got != 0 {
		t.Fatalf("oldest = %v after a late mark for an acknowledged LSN, want 0", got)
	}
	// A genuinely newer record still registers.
	a.note(11, now)
	if got := a.oldest(now + int64(time.Second)); got != time.Second {
		t.Fatalf("oldest = %v, want 1s", got)
	}
}

// tornReopen writes a few records, closes, and chops the last segment so that
// reopening leaves the gap in the numbering that recovery makes when it cannot
// tell which LSNs already went downstream.
func tornReopen(t *testing.T, dir string) {
	t.Helper()
	sink := &recorder{}
	b := openBuf(t, dir, sink, fast(WithSync(SyncAlways, 0))...)
	ctx := context.Background()
	for i := range 5 {
		if err := b.Write(ctx, fmt.Sprintf("old-%d", i)); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	closeBuf(t, b)

	segs, err := filepath.Glob(filepath.Join(dir, "*.log"))
	if err != nil || len(segs) == 0 {
		t.Fatalf("no segments in %s: %v", dir, err)
	}
	slices.Sort(segs)
	last := segs[len(segs)-1]
	st, err := os.Stat(last)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(last, st.Size()/2); err != nil {
		t.Fatal(err)
	}
}

// DropOldest has to keep freeing capacity after a recovery gap. The records it
// shed are counted off from the acknowledged mark, and if that mark stays parked
// below a stretch that holds nothing, the policy sheds nothing at all and every
// writer waits for a sink that is never coming back.
func TestDropOldestKeepsWorkingAcrossARecoveryGap(t *testing.T) {
	dir := t.TempDir()
	tornReopen(t, dir)

	dead := &recorder{}
	dead.failAll.Store(true)
	b := openBuf(t, dir, dead, fast(
		WithCapacity(8, 0),
		WithOnFull(DropOldest()),
		WithRetry(Backoff{Initial: time.Millisecond, Max: 5 * time.Millisecond, Jitter: 0}, 0),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	// Well past the capacity, against a sink that never accepts anything.
	// DropOldest must never park a writer.
	for i := range 40 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := b.Write(ctx, fmt.Sprintf("new-%d", i))
		cancel()
		if err != nil {
			t.Fatalf("write %d: %v; DropOldest stopped freeing capacity after the recovery gap", i, err)
		}
	}
}

// The other half of the same behaviour, stated directly: the mark moves past a
// stretch that carries no record without waiting for a delivery, because
// nothing in that stretch can ever be delivered.
func TestRecoveryGapIsAcknowledgedWithoutDelivery(t *testing.T) {
	dir := t.TempDir()
	tornReopen(t, dir)

	dead := &recorder{}
	dead.failAll.Store(true)
	b := openBuf(t, dir, dead, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Max: 5 * time.Millisecond, Jitter: 0}, 0),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	before := b.Stats().Checkpoint
	if err := b.Write(context.Background(), "after the gap"); err != nil {
		t.Fatalf("Write: %v", err)
	}
	// Nothing is ever delivered, so any progress in the mark is the empty
	// stretch being accounted for.
	waitFor(t, 5*time.Second, func() bool { return b.Stats().Checkpoint > before })
	if s := b.Stats(); s.Flushed != 0 {
		t.Fatalf("Stats.Flushed = %d, want 0: the sink never accepted anything", s.Flushed)
	}
}

// Opening a buffer after a crash and closing it again without writing leaves a
// recovery segment that holds nothing. Flush must not then wait for records
// that were never written.
func TestFlushReturnsAfterAnUnusedRecoveryReopen(t *testing.T) {
	dir := t.TempDir()
	tornReopen(t, dir)

	closeBuf(t, openBuf(t, dir, &recorder{}, fast()...)) // opens the gap, writes nothing

	sink := &recorder{}
	b := openBuf(t, dir, sink, fast()...)
	defer closeBuf(t, b)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := b.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v; it is waiting for records the recovery segment never held", err)
	}
}

// dlqRecorder counts every attempt the dead-letter sink is given, which is what
// separates "retried and eventually landed" from "took it first time".
type dlqRecorder struct {
	recorder
	attempts atomic.Int64

	amu   sync.Mutex
	perID map[uint64]int
}

func (d *dlqRecorder) Flush(ctx context.Context, b Batch[string]) error {
	d.attempts.Add(1)
	d.amu.Lock()
	if d.perID == nil {
		d.perID = map[uint64]int{}
	}
	d.perID[b.ID]++
	d.amu.Unlock()
	return d.recorder.Flush(ctx, b)
}

// attemptsPerBatch reports how many times each batch was offered. The flusher
// is free to cut batches wherever it likes, so a total attempt count says
// nothing on its own; the per-batch count is the configured limit.
func (d *dlqRecorder) attemptsPerBatch() map[uint64]int {
	d.amu.Lock()
	defer d.amu.Unlock()
	return maps.Clone(d.perID)
}

func TestDeadLetterRetriesBeforeDropping(t *testing.T) {
	// A dead-letter sink that blips must not cost the records. Before the
	// dead-letter sink was retried, the first error discarded the whole batch.
	sink := &recorder{}
	sink.failAll.Store(true)
	dlq := &dlqRecorder{}
	dlq.failures.Store(2) // two blips, then it accepts

	b := openBuf(t, t.TempDir(), sink, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 1),
		WithDeadLetter[string](dlq),
		WithDeadLetterRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 5),
	)...)
	ctx := context.Background()
	want := []string{"e0", "e1", "e2"}
	for _, v := range want {
		if err := b.Write(ctx, v); err != nil {
			t.Fatal(err)
		}
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	closeBuf(t, b)

	if got := dlq.seen(); !slices.Equal(got, want) {
		t.Fatalf("dead-letter sink saw %q, want %q: a transient dead-letter failure must not lose the batch", got, want)
	}
	if got := dlq.attempts.Load(); got != 3 {
		t.Fatalf("dead-letter sink was called %d times, want 3 (two failures then success)", got)
	}
	if s := b.Stats(); s.DeadLettered != 3 || s.Dropped != 0 {
		t.Fatalf("Stats reports %d dead-lettered and %d dropped, want 3 and 0", s.DeadLettered, s.Dropped)
	}
}

func TestDeadLetterExhaustsAttemptsAndDrops(t *testing.T) {
	// Bounded is the other half of the contract: a dead-letter sink that is
	// also down must not wedge the pipeline behind it.
	sink := &recorder{}
	sink.failAll.Store(true)
	dlq := &dlqRecorder{}
	dlq.failAll.Store(true)

	c := newCounters()
	b := openBuf(t, t.TempDir(), sink, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 1),
		WithDeadLetter[string](dlq),
		WithDeadLetterRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 2),
		WithObserver(c.observer()),
	)...)
	ctx := context.Background()
	for i := range 4 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: an exhausted dead-letter sink must still advance the checkpoint: %v", err)
	}
	closeBuf(t, b)

	for id, n := range dlq.attemptsPerBatch() {
		if n != 2 {
			t.Fatalf("dead-letter sink was offered batch %d %d times, want exactly the 2 attempts configured", id, n)
		}
	}
	if s := b.Stats(); s.Dropped != 4 || s.DeadLettered != 0 {
		t.Fatalf("Stats reports %d dropped and %d dead-lettered, want 4 and 0", s.Dropped, s.DeadLettered)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.drops[ReasonRetriesExhausted] != 4 {
		t.Fatalf("ReasonRetriesExhausted drops = %d, want 4", c.drops[ReasonRetriesExhausted])
	}
	dlqFlushes := 0
	for _, f := range c.flushes {
		if f.DeadLetter {
			dlqFlushes++
		}
	}
	if want := int(dlq.attempts.Load()); dlqFlushes != want {
		t.Fatalf("OnFlush reported %d dead-letter attempts, want %d: a dead-letter sink stuck retrying must be visible", dlqFlushes, want)
	}
}

func TestDeadLetterRetryAbandonedByDropOldest(t *testing.T) {
	// A batch waiting out its dead-letter backoff holds capacity, and only
	// abandoning it whole gives that capacity back. Without the floor check in
	// the dead-letter loop, DropOldest — the one policy that exists never to
	// block — would block here.
	sink := &recorder{}
	sink.failAll.Store(true)
	dlq := &dlqRecorder{}
	dlq.failAll.Store(true)

	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(2, 0),
		WithOnFull(DropOldest()),
		WithRetry(Backoff{Initial: time.Millisecond, Jitter: 0}, 1),
		WithDeadLetter[string](dlq),
		// Long enough that the write below can only get through by abandoning
		// the batch, not by outwaiting the backoff.
		WithDeadLetterRetry(Backoff{Initial: time.Hour, Jitter: 0}, 0),
	)...)
	// A batch parked in an hour-long backoff cannot drain, so Close gives up
	// waiting rather than returning cleanly. That is the point of the setup.
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		b.Close(ctx)
	}()

	ctx := context.Background()
	for i := range 2 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 5*time.Second, func() bool { return dlq.attempts.Load() > 0 })

	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Write(wctx, "e2"); err != nil {
		t.Fatalf("Write under DropOldest: %v; capacity held by a batch parked in dead-letter backoff must be reclaimable", err)
	}
}

func TestDecodeFailureHandlerSeesPayload(t *testing.T) {
	// Quarantine is the caller's to implement; the buffer's job is to hand over
	// the LSN and the stored bytes.
	dir := t.TempDir()
	sink := &recorder{}

	type seen struct {
		lsn     uint64
		payload string
	}
	var mu sync.Mutex
	var got []seen

	b, err := Open[string](dir, sink, poisonCodec{}, fast(
		WithOnDecodeFailure(func(f DecodeFailure) DecodeAction {
			mu.Lock()
			defer mu.Unlock()
			// Payload aliases the read buffer, so it is copied here exactly as
			// the doc comment tells a caller to.
			got = append(got, seen{lsn: f.LSN, payload: string(f.Payload)})
			return DropRecord
		}),
	)...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	ctx := context.Background()
	for _, v := range []string{"a", "poison", "b"} {
		if err := b.Write(ctx, v); err != nil {
			t.Fatal(err)
		}
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	closeBuf(t, b)

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("handler ran %d times, want 1", len(got))
	}
	if got[0].payload != "poison" {
		t.Fatalf("handler saw payload %q, want %q", got[0].payload, "poison")
	}
	if got[0].lsn == 0 {
		t.Fatal("handler saw LSN 0, want the record's own sequence number")
	}
	if s := b.Stats(); s.Dropped != 1 {
		t.Fatalf("Stats.Dropped = %d, want 1: DropRecord must keep the behaviour it replaced", s.Dropped)
	}
	if want := []string{"a", "b"}; !slices.Equal(sink.seen(), want) {
		t.Fatalf("sink saw %q, want %q: DropRecord must not disturb the records around it", sink.seen(), want)
	}
}

func TestDecodeFailureStopsAndReplays(t *testing.T) {
	// The scenario the option exists for: a codec that changed between runs
	// meets a backlog the previous build wrote. Stopping must keep every record
	// from the poisoned one on, so a restart with a codec that understands them
	// still delivers them. Nothing may go missing across the three opens.
	dir := t.TempDir()
	want := []string{"a", "b", "poison", "c", "d"}
	ctx := context.Background()

	// Round one: a codec that has no trouble with them writes them down, and a
	// sink that is down from the outset leaves the whole lot in the backlog.
	first := &recorder{}
	first.failAll.Store(true)
	// Retries stay unbounded (the default) so the batch is never given up on
	// and dropped: the point is to leave it in the log for the next open.
	b := openBuf(t, dir, first, fast()...)
	for _, v := range want {
		if err := b.Write(ctx, v); err != nil {
			t.Fatal(err)
		}
	}
	cctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	if err := b.Close(cctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close against a failing sink = %v, want its deadline", err)
	}

	// Round two: the new build's codec cannot read what the old one wrote.
	// Any undispatched prefix stays in the log along with the poisoned record.
	var quarantined atomic.Value
	second := &recorder{}
	b2, err := Open[string](dir, second, poisonCodec{}, fast(
		WithOnDecodeFailure(func(f DecodeFailure) DecodeAction {
			quarantined.Store(string(f.Payload))
			return StopBuffer
		}),
	)...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool { return b2.Stats().Err != nil })
	if got, _ := quarantined.Load().(string); got != "poison" {
		t.Fatalf("handler was given %q, want %q", got, "poison")
	}
	if werr := b2.Write(ctx, "late"); !errors.Is(werr, ErrFailed) {
		t.Fatalf("Write on a stopped buffer = %v, want ErrFailed: a buffer that will never drain must say so", werr)
	}
	// Close reports the failure rather than pretending the buffer drained.
	cctx2, cancel2 := context.WithTimeout(ctx, 5*time.Second)
	defer cancel2()
	if err := b2.Close(cctx2); err == nil {
		t.Fatal("Close on a stopped buffer returned nil, want the decode failure that stopped it")
	}

	// Round three: the codec understands them again. Everything the stopped
	// buffer held back must arrive in order.
	third := &recorder{}
	b3 := openBuf(t, dir, third, fast()...)
	defer closeBuf(t, b3)
	rest := want[len(second.seen()):]
	waitFor(t, 5*time.Second, func() bool { return len(third.seen()) == len(rest) })

	if got := third.seen(); !slices.Equal(got, rest) {
		t.Fatalf("after the codec was fixed the sink saw %q, want %q: StopBuffer must keep every record from the poisoned one on", got, rest)
	}
	if !slices.Contains(third.seen(), "poison") {
		t.Fatal("the record that stopped the buffer was not redelivered; StopBuffer exists to keep it")
	}
	if got := slices.Concat(second.seen(), third.seen()); !slices.Equal(got, want) {
		t.Fatalf("across the three opens the sinks saw %q, want %q: no record may be lost to a codec change", got, want)
	}
}

func TestStopBufferDoesNotWaitForADeliverySlot(t *testing.T) {
	dir := t.TempDir()
	sink := &recorder{}
	sink.fail(errSink)
	b, err := Open[string](dir, sink, poisonCodec{}, fast(
		WithFlush(2, 0, time.Hour),
		WithRetry(Backoff{Initial: time.Hour}, 0),
		WithOnDecodeFailure(func(DecodeFailure) DecodeAction { return StopBuffer }),
	)...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer b.Close(ctx)
	// The first two records hold the only delivery slot. The third is a
	// partial batch when the fourth stops the flusher.
	want := []string{"a", "b", "c", "poison"}
	if err := b.WriteBatch(ctx, want...); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(ctx); err == nil || !strings.Contains(err.Error(), "decode record 4") {
		t.Fatalf("Flush = %v, want the decode failure", err)
	}
	if err := b.Write(ctx, "late"); !errors.Is(err, ErrFailed) {
		t.Fatalf("write after StopBuffer = %v, want ErrFailed", err)
	}
	if err := b.Close(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("Close = %v, want a prompt failure", err)
	}
	up := &recorder{}
	closeBuf(t, openBuf(t, dir, up))
	if got := up.seen(); !slices.Equal(got, want) {
		t.Fatalf("replayed %v, want %v", got, want)
	}
}

func TestOversizedWriteFailsInsteadOfBlocking(t *testing.T) {
	// The bug this guards against is a write that never returns: capacity is
	// measured against the whole backlog, so a batch above it fails to reserve
	// even against an empty buffer, and Block waits for space that cannot exist.
	for _, tc := range []struct {
		name string
		cap  Option
		vs   []string
	}{
		{"records", WithCapacity(5, 0), make([]string, 10)},
		{"bytes", WithCapacity(0, 8), []string{"a record well past eight bytes"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := openBuf(t, t.TempDir(), &recorder{}, fast(tc.cap)...)
			defer closeBuf(t, b)

			// Generous next to the write, tight next to blocking for ever: if the
			// deadline is what ends the call, the check below says so.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			err := b.WriteBatch(ctx, tc.vs...)
			if !errors.Is(err, ErrTooLarge) {
				t.Fatalf("WriteBatch = %v, want ErrTooLarge", err)
			}
			if ctx.Err() != nil {
				t.Fatal("the context expired, so the write blocked rather than failing on its own")
			}
		})
	}
}

func TestOversizedWriteFailsUnderEveryPolicy(t *testing.T) {
	// No policy can make an impossible write possible. DropNewest is the one
	// that matters most: reporting success for a record that was never going to
	// be admitted would lose it silently.
	for name, p := range map[string]Policy{
		"block":       Block(),
		"reject":      Reject(),
		"drop_newest": DropNewest(),
		"drop_oldest": DropOldest(),
	} {
		t.Run(name, func(t *testing.T) {
			b := openBuf(t, t.TempDir(), &recorder{}, fast(
				WithCapacity(5, 0),
				WithMaxRecordBytes(2),
				WithFlush(10, 0, time.Hour),
				WithOnFull(p),
			)...)
			defer closeBuf(t, b)

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := b.WriteBatch(ctx, make([]string, 10)...); !errors.Is(err, ErrTooLarge) {
				t.Fatalf("WriteBatch = %v, want ErrTooLarge", err)
			}
			if s := b.Stats(); s.Written != 0 {
				t.Fatalf("Written = %d, want 0; the write was refused, so nothing was accepted", s.Written)
			}

			// The batch would fit in an empty buffer, but one record never
			// can. No policy should touch the existing backlog to admit it.
			if err := b.WriteBatch(ctx, "aa", "bb", "cc", "dd", "ee"); err != nil {
				t.Fatal(err)
			}
			if err := b.WriteBatch(ctx, "ok", "big"); !errors.Is(err, ErrTooLarge) {
				t.Fatalf("oversized record at capacity: %v, want ErrTooLarge", err)
			}
			if s := b.Stats(); s.Dropped != 0 || s.PendingRecords != 5 {
				t.Fatalf("oversized record changed the backlog: %+v", s)
			}
		})
	}
}

func TestUnlimitedCapacityAdmitsAnyWrite(t *testing.T) {
	// Zero means unlimited, so the size check must not fire on it.
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast(WithCapacity(0, 0))...)
	defer closeBuf(t, b)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	vs := make([]string, 500)
	for i := range vs {
		vs[i] = fmt.Sprintf("e%d", i)
	}
	if err := b.WriteBatch(ctx, vs...); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
}

func TestPolicySeesWaitedGrowing(t *testing.T) {
	// Waited has to measure this write, so it starts near zero however stale the
	// backlog already is, and grows as the write is reconsidered.
	sink := &recorder{}
	sink.failAll.Store(true)

	var mu sync.Mutex
	var waits []time.Duration
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(1, 0),
		WithRetry(Backoff{Initial: 5 * time.Millisecond, Max: 10 * time.Millisecond, Jitter: 0}, 0),
		WithOnFull(PolicyFunc(func(_ context.Context, s State) Decision {
			mu.Lock()
			waits = append(waits, s.Waited)
			n := len(waits)
			mu.Unlock()
			if n >= 5 {
				return DecisionReject // terminate rather than block for ever
			}
			return DecisionBlock
		})),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := range 10 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); errors.Is(err, ErrFull) {
			break
		} else if err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(waits) < 2 {
		t.Fatalf("the policy was consulted %d times, too few to say anything about Waited", len(waits))
	}
	if waits[0] > 50*time.Millisecond {
		t.Fatalf("first Waited = %v, want near zero: it measures this write, not the backlog", waits[0])
	}
	if waits[len(waits)-1] <= waits[0] {
		t.Fatalf("Waited did not grow across reconsiderations: %v", waits)
	}
}

func TestWaitedDrivesAPerWriteDeadline(t *testing.T) {
	// The capability the age-based BlockThenDropOldest deliberately does not
	// offer: a deadline belonging to the write rather than to the backlog.
	sink := &recorder{}
	sink.failAll.Store(true)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(5, 0),
		WithRetry(Backoff{Initial: 5 * time.Millisecond, Max: 10 * time.Millisecond, Jitter: 0}, 0),
		WithOnFull(PolicyFunc(func(_ context.Context, s State) Decision {
			if s.Waited > 50*time.Millisecond {
				return DecisionDropOldest
			}
			return DecisionBlock
		})),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := range 30 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("write %d: %v; the deadline passed, so the policy must shed instead of blocking on", i, err)
		}
	}
	if s := b.Stats(); s.Dropped == 0 {
		t.Fatal("nothing was dropped, so the writes cannot have gone through the shedding path")
	}
}

func TestFlushReturnsWhenRecordsWereDropped(t *testing.T) {
	// Flush waits for records to be resolved, not delivered. A batch that ran
	// out of attempts with no dead-letter sink is resolved: it will never reach
	// the sink, and Flush must not wait for something that cannot happen.
	sink := &recorder{}
	sink.failAll.Store(true)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Max: 2 * time.Millisecond, Jitter: 0}, 1),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := range 20 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	fctx, fcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer fcancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: %v; the records were dropped rather than delivered, and Flush waits for records to be resolved", err)
	}
	s := b.Stats()
	if s.Flushed != 0 {
		t.Fatalf("Flushed = %d, want 0: the sink failed every attempt", s.Flushed)
	}
	if s.Dropped == 0 {
		t.Fatal("nothing was dropped, so this does not exercise the resolved-but-not-delivered path")
	}
	if s.PendingRecords != 0 {
		t.Fatalf("PendingRecords = %d, want 0: Flush returned, so nothing written before it is still pending", s.PendingRecords)
	}
}

// errPermanentSink is a stand-in for a destination that has given a verdict:
// the batch is malformed and asking again will not change that.
var errRejected = fmt.Errorf("row exceeds column width: %w", ErrPermanent)

func TestPermanentErrorSkipsRemainingAttempts(t *testing.T) {
	// A verdict is a verdict on the first attempt. Spending the other nine to
	// collect it again is the "consuming all attempts unnecessarily" half.
	sink := &recorder{}
	sink.fail(errRejected)
	dlq := &recorder{}
	b := openBuf(t, t.TempDir(), sink, fast(
		WithRetry(Backoff{Initial: 50 * time.Millisecond, Max: time.Second, Jitter: 0}, 10),
		WithDeadLetter[string](dlq),
	)...)
	defer closeBuf(t, b)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Write(ctx, "e0"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	if n := sink.calls(); n != 1 {
		t.Fatalf("primary sink was called %d times, want 1: ErrPermanent means stop asking", n)
	}
	if got := dlq.seen(); len(got) != 1 || got[0] != "e0" {
		t.Fatalf("dead-letter sink saw %v, want [e0]", got)
	}
	if s := b.Stats(); s.DeadLettered != 1 {
		t.Fatalf("DeadLettered = %d, want 1", s.DeadLettered)
	}
}

func TestPermanentErrorDoesNotWedgeThePipeline(t *testing.T) {
	// The headline case. Under stock settings a rejected batch retries forever,
	// holding the only in-flight slot and pinning the low-water mark, so the
	// whole pipeline stops behind it. Classification is what lets the buffer
	// step over it.
	var rejectFirst atomic.Bool
	rejectFirst.Store(true)
	var delivered []string
	var mu sync.Mutex
	sink := SinkFunc[string](func(_ context.Context, batch Batch[string]) error {
		if batch.ID == 1 && rejectFirst.Load() {
			return errRejected
		}
		mu.Lock()
		defer mu.Unlock()
		delivered = append(delivered, batch.Records...)
		return nil
	})

	// Deliberately stock: retry forever, one delivery at a time. These are the
	// defaults that turn one bad batch into a stalled application.
	b := openBuf(t, t.TempDir(), sink,
		WithSync(SyncNever, 0),
		WithFlush(1, 0, 5*time.Millisecond),
		WithCheckpointInterval(5*time.Millisecond),
		WithCapacity(4, 0),
	)
	defer closeBuf(t, b)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range 20 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("write %d: %v; the rejected batch is wedging the pipeline", i, err)
		}
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	mu.Lock()
	got := len(delivered)
	mu.Unlock()
	if got < 19 {
		t.Fatalf("delivered %d records, want the 19 that follow the rejected batch", got)
	}
	if s := b.Stats(); s.Dropped != 1 {
		t.Fatalf("Dropped = %d, want 1: the rejected batch had nowhere to go", s.Dropped)
	}
}

func TestFailBufferKeepsRecordsForReplay(t *testing.T) {
	// The fault is the destination, not the batch, so nothing may be disposed
	// of: a restart with working credentials has to find every record.
	dir := t.TempDir()
	sink := &recorder{}
	sink.fail(errors.New("401 unauthorized"))
	dlq := &recorder{}
	b := openBuf(t, dir, sink, fast(
		WithDeadLetter[string](dlq),
		WithOnSinkError(func(SinkFailure) RetryDecision {
			return RetryDecision{Action: FailBuffer}
		}),
	)...)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// One call, so the first batch cannot reach the failing sink and stop the
	// buffer while the rest of the setup is still being written.
	if err := b.WriteBatch(ctx, "e0", "e1", "e2", "e3", "e4"); err != nil {
		t.Fatalf("write: %v", err)
	}

	// The failure has to reach a writer rather than only Stats.
	deadline := time.Now().Add(2 * time.Second)
	var writeErr error
	for time.Now().Before(deadline) {
		if writeErr = b.Write(ctx, "after"); writeErr != nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !errors.Is(writeErr, ErrFailed) {
		t.Fatalf("Write after FailBuffer = %v, want ErrFailed", writeErr)
	}
	if s := b.Stats(); s.Err == nil {
		t.Fatal("Stats().Err is nil, so nothing records why the buffer stopped")
	} else if s.DeadLettered != 0 || s.Dropped != 0 {
		t.Fatalf("DeadLettered=%d Dropped=%d, want 0 and 0: FailBuffer disposes of nothing", s.DeadLettered, s.Dropped)
	}
	if got := dlq.seen(); len(got) != 0 {
		t.Fatalf("dead-letter sink saw %v, want nothing", got)
	}
	cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer ccancel()
	_ = b.Close(cctx) // returns the fatal error by design

	// Reopen with a healthy sink: everything written must still be there.
	healthy := &recorder{}
	b2 := openBuf(t, dir, healthy, fast()...)
	defer closeBuf(t, b2)
	rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer rcancel()
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(healthy.seen()) >= 5 {
			break
		}
		_ = b2.Flush(rctx)
		time.Sleep(10 * time.Millisecond)
	}
	if got := healthy.seen(); len(got) < 5 {
		t.Fatalf("after reopen the sink saw %v, want the 5 records FailBuffer kept", got)
	}
}

func TestRetryAfterOverridesTheBackoff(t *testing.T) {
	// The ladder is deliberately far away from the override in both directions,
	// so neither result can be produced by the ladder alone.
	for _, tc := range []struct {
		name     string
		override time.Duration
		ladder   Backoff
		min, max time.Duration
	}{
		// Ladder far shorter than the override: waiting longer proves the
		// override was used.
		{"slower than the ladder", 200 * time.Millisecond,
			Backoff{Initial: time.Millisecond, Max: 2 * time.Millisecond, Jitter: 0},
			150 * time.Millisecond, 2 * time.Second},
		// Ladder far longer: returning sooner proves the same.
		{"faster than the ladder", 20 * time.Millisecond,
			Backoff{Initial: 5 * time.Second, Max: 10 * time.Second, Jitter: 0},
			10 * time.Millisecond, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink := &recorder{}
			sink.failures.Store(2) // fail twice, then accept
			sink.failWith.Store(func() *error {
				e := RetryAfter(tc.override, errors.New("throttled"))
				return &e
			}())
			b := openBuf(t, t.TempDir(), sink, fast(WithRetry(tc.ladder, 0))...)
			defer closeBuf(t, b)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := b.Write(ctx, "e0"); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := b.Flush(ctx); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			gaps := sink.gaps()
			if len(gaps) < 2 {
				t.Fatalf("only %d gaps between attempts, want 2", len(gaps))
			}
			for i, g := range gaps[:2] {
				if g < tc.min || g > tc.max {
					t.Fatalf("gap %d was %v, want between %v and %v: the sink's delay must replace the ladder", i, g, tc.min, tc.max)
				}
			}
		})
	}
}

func TestClassifierDoesNotRunOnShutdownCancellation(t *testing.T) {
	// Close's deadline cancels the delivery context and the sink returns that
	// like any other error. A handler shown it could reasonably call the batch
	// permanent — so the classification must not be acted on during shutdown,
	// or records are dead-lettered by a timeout rather than by a verdict.
	dir := t.TempDir()
	sink := &recorder{}
	sink.delay.Store(int64(time.Hour)) // blocks until its context is cancelled
	dlq := &recorder{}
	b := openBuf(t, dir, sink, fast(
		WithDeadLetter[string](dlq),
		WithOnSinkError(func(SinkFailure) RetryDecision {
			return RetryDecision{Action: DeadLetterBatch}
		}),
	)...)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := range 3 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	time.Sleep(50 * time.Millisecond) // let the batch reach the sink

	cctx, ccancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer ccancel()
	_ = b.Close(cctx) // times out by design

	if s := b.Stats(); s.DeadLettered != 0 || s.Dropped != 0 {
		t.Fatalf("DeadLettered=%d Dropped=%d, want 0 and 0: the shutdown cancelled the sink, it did not reject the batch", s.DeadLettered, s.Dropped)
	}
	if got := dlq.seen(); len(got) != 0 {
		t.Fatalf("dead-letter sink saw %v during a shutdown, want nothing", got)
	}

	// And the records survived to be delivered by the next run.
	healthy := &recorder{}
	b2 := openBuf(t, dir, healthy, fast()...)
	defer closeBuf(t, b2)
	rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer rcancel()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(healthy.seen()) >= 3 {
			break
		}
		_ = b2.Flush(rctx)
		time.Sleep(10 * time.Millisecond)
	}
	if got := healthy.seen(); len(got) < 3 {
		t.Fatalf("after reopen the sink saw %v, want the 3 records the shutdown kept", got)
	}
}

// The handler must not even be asked about an error Close caused, on either
// sink. Its answer would be discarded, but the call itself can block the
// shutdown, panic, or count a rejection that never happened.
func TestClassifierIsNotCalledForShutdownCancellation(t *testing.T) {
	for _, deadLetter := range []bool{false, true} {
		t.Run(fmt.Sprintf("deadLetter=%v", deadLetter), func(t *testing.T) {
			blocked := &recorder{}
			blocked.delay.Store(int64(time.Hour)) // blocks until its context is cancelled
			sink, dlq := Sink[string](blocked), &recorder{}
			if deadLetter {
				// The primary rejects outright, so the batch reaches the
				// dead-letter sink, and that is the one left blocked.
				rejecting := &recorder{}
				rejecting.fail(ErrPermanent)
				sink, dlq = rejecting, blocked
			}
			var calls atomic.Int64
			b := openBuf(t, t.TempDir(), sink, fast(
				WithDeadLetter[string](dlq),
				WithOnSinkError(func(f SinkFailure) RetryDecision {
					if f.DeadLetter == deadLetter {
						calls.Add(1)
					}
					return RetryDecision{Action: DeadLetterBatch}
				}),
			)...)
			if err := b.Write(context.Background(), "x"); err != nil {
				t.Fatal(err)
			}
			waitFor(t, 5*time.Second, func() bool { return blocked.calls() > 0 })

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			if err := b.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Close = %v, want the deadline and nothing else", err)
			}
			if n := calls.Load(); n != 0 {
				t.Fatalf("handler called %d times for the shutdown's own cancellation, want 0", n)
			}
		})
	}
}

func TestDeadLetterSinkClassification(t *testing.T) {
	// A dead-letter sink that rejects permanently has nowhere further to send
	// the batch, so the verdict means give up now rather than work through the
	// three default attempts to the same place.
	sink := &recorder{}
	sink.fail(errSink)
	dlq := &recorder{}
	dlq.fail(errRejected)

	var sawDeadLetter atomic.Bool
	b := openBuf(t, t.TempDir(), sink, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Max: 2 * time.Millisecond, Jitter: 0}, 1),
		WithDeadLetter[string](dlq),
		WithOnSinkError(func(f SinkFailure) RetryDecision {
			if f.DeadLetter {
				sawDeadLetter.Store(true)
				return RetryDecision{Action: DeadLetterBatch}
			}
			return RetryDecision{} // the primary sink retries normally
		}),
	)...)
	defer closeBuf(t, b)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Write(ctx, "e0"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if !sawDeadLetter.Load() {
		t.Fatal("the handler never saw SinkFailure.DeadLetter, so it cannot answer the two sinks differently")
	}
	if n := dlq.calls(); n != 1 {
		t.Fatalf("dead-letter sink was called %d times, want 1 rather than the default 3", n)
	}
	if s := b.Stats(); s.Dropped != 1 || s.DeadLettered != 0 {
		t.Fatalf("Dropped=%d DeadLettered=%d, want 1 and 0", s.Dropped, s.DeadLettered)
	}
}

func TestNoClassifierIsUnchanged(t *testing.T) {
	// The compatibility guard: a plain error with no handler and no sentinel
	// retries on the ladder exactly as it always did.
	sink := &recorder{}
	sink.failures.Store(3)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithRetry(Backoff{Initial: time.Millisecond, Max: 5 * time.Millisecond, Jitter: 0}, 0),
	)...)
	defer closeBuf(t, b)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Write(ctx, "e0"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := sink.seen(); len(got) != 1 || got[0] != "e0" {
		t.Fatalf("sink saw %v, want [e0] after retrying through the failures", got)
	}
	if s := b.Stats(); s.Dropped != 0 || s.DeadLettered != 0 {
		t.Fatalf("Dropped=%d DeadLettered=%d, want 0 and 0: a plain error is transient", s.Dropped, s.DeadLettered)
	}
}

func TestObserverReportsRetryAction(t *testing.T) {
	// A rejection and an outage must not be the same increment on the same
	// counter: they want opposite responses from whoever is paged.
	sink := &recorder{}
	sink.fail(errRejected)
	var mu sync.Mutex
	var actions []RetryAction
	b := openBuf(t, t.TempDir(), sink, fast(
		WithObserver(Observer{OnFlush: func(f FlushInfo) {
			if f.Err != nil {
				mu.Lock()
				actions = append(actions, f.Action)
				mu.Unlock()
			}
		}}),
	)...)
	defer closeBuf(t, b)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Write(ctx, "e0"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(actions) != 1 || actions[0] != DeadLetterBatch {
		t.Fatalf("OnFlush reported actions %v, want one DeadLetterBatch", actions)
	}
	if DeadLetterBatch.String() != "dead_letter" {
		t.Fatalf("RetryAction.String() = %q, want a usable metric label", DeadLetterBatch.String())
	}
}

// An option that cannot mean what was asked for used to fall back to its
// default without a word. Open now refuses it, before it touches the directory.
func TestOpenRejectsInvalidOptions(t *testing.T) {
	for _, tc := range []struct {
		name string
		opt  Option
	}{
		{"unknown sync mode", WithSync(SyncMode(99), 0)},
		{"negative sync interval", WithSync(SyncPeriodic, -time.Millisecond)},
		{"negative segment size", WithSegmentBytes(-1)},
		{"negative record size", WithMaxRecordBytes(-1)},
		{"record size past the header", WithMaxRecordBytes(1 << 32)},
		{"negative record capacity", WithCapacity(-1, 0)},
		{"negative byte capacity", WithCapacity(0, -1)},
		{"negative flush records", WithFlush(-1, 0, 0)},
		{"negative flush interval", WithFlush(0, 0, -time.Second)},
		{"negative in-flight", WithMaxInFlight(-1)},
		{"negative attempts", WithRetry(Backoff{}, -1)},
		{"negative dead-letter attempts", WithDeadLetterRetry(Backoff{}, -1)},
		{"negative checkpoint interval", WithCheckpointInterval(-time.Second)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "buf")
			b, err := Open[string](dir, &recorder{}, stringCodec{}, tc.opt)
			if err == nil {
				b.Close(context.Background())
				t.Fatal("Open accepted it")
			}
			if !errors.Is(err, ErrInvalidOption) {
				t.Fatalf("Open = %v, want ErrInvalidOption", err)
			}
			if _, serr := os.Stat(dir); !os.IsNotExist(serr) {
				t.Fatalf("Open created %s before rejecting the option", dir)
			}
		})
	}

	// Zero keeps its documented meaning everywhere.
	b := openBuf(t, t.TempDir(), &recorder{}, WithFlush(0, 0, 0), WithMaxInFlight(0),
		WithCheckpointInterval(0), WithCapacity(0, 0), WithSync(SyncNever, 0), WithMaxRecordBytes(0))
	closeBuf(t, b)
}

// A buffer that must come back unattended can opt into losing the damaged part
// of a segment rather than all of it. Whatever is delivered after that must
// still be keyed by the numbers it was written under.
func TestSalvageLetsADamagedBufferDeliverTheRest(t *testing.T) {
	dir := t.TempDir()
	const total = 60
	down := &recorder{}
	down.failAll.Store(true)
	b := openBuf(t, dir, down, fast(WithSegmentBytes(128))...)
	for i := range total {
		if err := b.Write(context.Background(), fmt.Sprintf("e%03d", i)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_ = b.Close(ctx)

	segs, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	slices.Sort(segs)
	if len(segs) < 3 {
		t.Fatalf("need at least 3 segments, got %d", len(segs))
	}
	// Flip a payload byte in the second record of a middle segment: records
	// are an 8-byte header and a 4-byte payload.
	f, err := os.OpenFile(segs[1], os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var one [1]byte
	f.ReadAt(one[:], 12+8+1)
	one[0] ^= 0x40
	f.WriteAt(one[:], 12+8+1)
	f.Close()

	if _, err := Open[string](dir, &recorder{}, stringCodec{}, fast()...); err == nil {
		t.Fatal("Open without WithSalvage accepted interior corruption")
	}

	var salvaged []Salvage
	up := &recorder{}
	b2, err := Open[string](dir, up, stringCodec{}, fast(WithSalvage(func(s Salvage) { salvaged = append(salvaged, s) }))...)
	if err != nil {
		t.Fatalf("Open with WithSalvage: %v", err)
	}
	defer closeBuf(t, b2)
	if len(salvaged) != 1 || salvaged[0].Path != segs[1] {
		t.Fatalf("salvage reports = %+v, want one for %s", salvaged, segs[1])
	}
	waitFor(t, 5*time.Second, func() bool {
		got := up.seen()
		return len(got) > 0 && got[len(got)-1] == fmt.Sprintf("e%03d", total-1)
	})

	up.mu.Lock()
	defer up.mu.Unlock()
	var delivered int
	for _, bt := range up.batches {
		for i, r := range bt.Records {
			if want := fmt.Sprintf("e%03d", bt.ID+uint64(i)-1); r != want {
				t.Fatalf("key %d delivered %q, want %q: salvage must not renumber records", bt.ID+uint64(i), r, want)
			}
			delivered++
		}
	}
	if delivered >= total {
		t.Fatalf("delivered %d of %d records, so nothing was cut", delivered, total)
	}
}

// A segment at the head of the log that disappears without having been
// delivered — deleted by hand, or left out of a restore — takes its records with
// it. Recovery checks every link between the segments that remain, so only the
// first one's link is left to compare against the checkpoint, and Open has to
// refuse rather than step over what that segment held.
func TestOpenRefusesAMissingHeadSegment(t *testing.T) {
	dir := t.TempDir()
	down := &recorder{}
	down.failAll.Store(true)
	b := openBuf(t, dir, down, fast(WithSegmentBytes(1))...)
	for _, s := range []string{"a", "b", "c"} {
		if err := b.Write(context.Background(), s); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = b.Close(ctx)

	segs, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	slices.Sort(segs)
	if len(segs) < 2 {
		t.Fatalf("need at least 2 segments, got %d", len(segs))
	}
	aside := filepath.Join(t.TempDir(), filepath.Base(segs[0]))
	if err := os.Rename(segs[0], aside); err != nil {
		t.Fatal(err)
	}
	if _, err := Open[string](dir, &recorder{}, stringCodec{}, fast()...); !errors.Is(err, wal.ErrCorrupt) {
		t.Fatalf("Open with the head segment missing = %v, want ErrCorrupt", err)
	}

	// The refusal must leave the directory as it found it, so putting the
	// segment back recovers every record.
	if err := os.Rename(aside, segs[0]); err != nil {
		t.Fatal(err)
	}
	up := &recorder{}
	b2 := openBuf(t, dir, up, fast()...)
	closeBuf(t, b2)
	if got := up.seen(); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("delivered %q after restoring the segment, want [a b c]", got)
	}
}

// The check must not mistake ordinary truncation for loss: segments deleted
// after their records were delivered leave a head that follows the checkpoint.
func TestOpenAcceptsAHeadTruncatedByDelivery(t *testing.T) {
	dir := t.TempDir()
	sink := &recorder{}
	b := openBuf(t, dir, sink, fast(WithSegmentBytes(1))...)
	for i := range 10 {
		if err := b.Write(context.Background(), fmt.Sprintf("e%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	closeBuf(t, b)
	if segs, _ := filepath.Glob(filepath.Join(dir, "*.log")); len(segs) != 1 {
		t.Fatalf("%d segments left after delivering everything, want 1", len(segs))
	}
	closeBuf(t, openBuf(t, dir, &recorder{}, fast()...))
}

// Open raises the mark past an empty head segment and the gap in front of it,
// and the truncation that follows deletes that segment. The raised mark has to
// be persisted first: the buffer only rewrites the checkpoint when it moves, so
// otherwise the file keeps the old value, and the next Open finds a head that
// follows something above it and refuses a log that lost nothing.
func TestRaisedCheckpointIsPersistedBeforeTheHeadGoes(t *testing.T) {
	dir := t.TempDir()
	reserve := func(lsn int) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "RESERVED"), fmt.Appendf(nil, "%d\n", lsn), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	opts := fast(WithCheckpointInterval(time.Hour))

	b := openBuf(t, dir, &recorder{}, opts...)
	for _, s := range []string{"a", "b", "c"} {
		if err := b.Write(context.Background(), s); err != nil {
			t.Fatal(err)
		}
	}
	closeBuf(t, b) // checkpoint 3

	// Each reopen above the reservation starts an empty segment past a gap:
	// first one following LSN 3, then one following the first.
	reserve(9)
	closeBuf(t, openBuf(t, dir, &recorder{}, opts...))
	reserve(19)
	closeBuf(t, openBuf(t, dir, &recorder{}, opts...))

	cp, err := wal.ReadCheckpoint(dir)
	if err != nil {
		t.Fatal(err)
	}
	if cp < 9 {
		t.Fatalf("checkpoint = %d after the empty head was deleted, want at least 9", cp)
	}
	closeBuf(t, openBuf(t, dir, &recorder{}, opts...))
}

func TestFlushReturnsPromptlyWhenBufferFails(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	sink := SinkFunc[string](func(context.Context, Batch[string]) error {
		close(started)
		<-release
		return errSink
	})
	b := openBuf(t, t.TempDir(), sink, fast(
		WithOnSinkError(func(SinkFailure) RetryDecision { return RetryDecision{Action: FailBuffer} }),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	if err := b.Write(context.Background(), "x"); err != nil {
		t.Fatal(err)
	}
	<-started

	flushErr := make(chan error, 1)
	go func() { flushErr <- b.Flush(context.Background()) }()
	time.Sleep(20 * time.Millisecond) // let Flush park on progress
	close(release)

	select {
	case err := <-flushErr:
		if !errors.Is(err, errSink) {
			t.Fatalf("Flush = %v, want error wrapping errSink", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Flush hung after the buffer failed")
	}
}

func TestFlushReturnsErrClosedWhenCloseAborts(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	sink := SinkFunc[string](func(context.Context, Batch[string]) error {
		close(started)
		<-release
		return errSink
	})
	b := openBuf(t, t.TempDir(), sink, fast()...)

	if err := b.Write(context.Background(), "x"); err != nil {
		t.Fatal(err)
	}
	<-started

	flushErr := make(chan error, 1)
	go func() { flushErr <- b.Flush(context.Background()) }()
	time.Sleep(20 * time.Millisecond)

	closeDone := make(chan error, 1)
	go func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		closeDone <- b.Close(cctx)
	}()
	time.Sleep(80 * time.Millisecond) // let Close time out and close abort
	close(release)
	<-closeDone

	select {
	case err := <-flushErr:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Flush = %v, want ErrClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Flush hung after Close aborted delivery")
	}
}

type notifyCodec struct {
	StringCodec
	decoded chan string
}

func (c notifyCodec) Decode(src []byte) (string, error) {
	v := string(src)
	c.decoded <- v
	return v, nil
}

func TestDropOldestShedsBufferedPartialBatchImmediately(t *testing.T) {
	sink := &recorder{}
	decoded := make(chan string, 5)
	b, err := Open[string](t.TempDir(), sink, notifyCodec{decoded: decoded}, fast(
		WithCapacity(4, 0),
		WithFlush(100, 0, time.Hour),
		WithOnFull(DropOldest()),
	)...)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBuf(t, b)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.WriteBatch(ctx, "a", "bbbb", "cc", "ddd"); err != nil {
		t.Fatal(err)
	}
	// Ensure the flusher has read all four before raising the floor.
	for range 4 {
		select {
		case <-decoded:
		case <-ctx.Done():
			t.Fatal("flusher did not read the partial batch")
		}
	}
	if err := b.Write(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	// One slot plus one for headroom. The suffix keeps its original IDs.
	if s := b.Stats(); s.Dropped != 2 || s.PendingRecords != 3 || s.PendingBytes != 6 {
		t.Fatalf("after dropping the prefix: %+v", s)
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := sink.seen(); !slices.Equal(got, []string{"cc", "ddd", "x"}) || sink.batches[0].ID != 3 {
		t.Fatalf("delivered %+v, want [cc ddd x] starting at 3", sink.batches)
	}
	if s := b.Stats(); s.PendingRecords != 0 || s.PendingBytes != 0 {
		t.Fatalf("suffix held capacity after flush: %+v", s)
	}
}

func TestFailBufferStopsExtraDispatchAndDoesNotHangClose(t *testing.T) {
	t.Run("no extra dispatch after failure", func(t *testing.T) {
		var calls atomic.Int32
		gate := make(chan struct{})
		sink := SinkFunc[string](func(context.Context, Batch[string]) error {
			if calls.Add(1) == 1 {
				<-gate
			}
			return errSink
		})
		b := openBuf(t, t.TempDir(), sink, fast(
			WithFlush(1, 0, time.Hour),
			WithMaxInFlight(1),
			WithOnSinkError(func(SinkFailure) RetryDecision { return RetryDecision{Action: FailBuffer} }),
		)...)

		if err := b.Write(context.Background(), "one"); err != nil {
			t.Fatal(err)
		}
		if err := b.Write(context.Background(), "two"); err != nil {
			t.Fatal(err)
		}
		// Give flusher time to pick up "two" and park on b.sem behind "one".
		waitFor(t, 5*time.Second, func() bool { return calls.Load() == 1 })
		time.Sleep(20 * time.Millisecond)
		close(gate)

		waitFor(t, 5*time.Second, func() bool { return b.Stats().Err != nil })
		closeDone := make(chan error, 1)
		go func() { closeDone <- b.Close(context.Background()) }()
		select {
		case <-closeDone:
		case <-time.After(5 * time.Second):
			t.Fatal("Close hung after FailBuffer")
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("sink was called %d times, want 1: a queued batch was dispatched after FailBuffer", got)
		}
	})

	t.Run("Close does not hang on sibling retrying delivery", func(t *testing.T) {
		var first, second atomic.Bool
		errFatal := errors.New("bad credentials")
		sink := SinkFunc[string](func(_ context.Context, b Batch[string]) error {
			if b.ID == 1 {
				first.Store(true)
				return errSink // retryable forever
			}
			second.Store(true)
			return errFatal // triggers FailBuffer
		})
		b := openBuf(t, t.TempDir(), sink, fast(
			WithFlush(1, 0, time.Hour),
			WithMaxInFlight(2),
			WithRetry(Backoff{Initial: time.Hour, Jitter: 0}, 0),
			WithOnSinkError(func(f SinkFailure) RetryDecision {
				if errors.Is(f.Err, errFatal) {
					return RetryDecision{Action: FailBuffer}
				}
				return RetryDecision{}
			}),
		)...)

		if err := b.Write(context.Background(), "retryable"); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 5*time.Second, func() bool { return b.Stats().Retries > 0 })
		if err := b.Write(context.Background(), "fatal"); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 5*time.Second, func() bool { return first.Load() && second.Load() && b.Stats().Err != nil })

		closed := make(chan error, 1)
		go func() { closed <- b.Close(context.Background()) }()
		select {
		case err := <-closed:
			if !errors.Is(err, errFatal) {
				t.Fatalf("Close = %v, want error wrapping errFatal", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close(context.Background()) deadlocked on a sibling delivery retrying after FailBuffer")
		}
	})
}

func TestFailBufferCancelsOtherSinkCalls(t *testing.T) {
	for _, deadLetter := range []bool{false, true} {
		t.Run(fmt.Sprintf("deadLetter=%t", deadLetter), func(t *testing.T) {
			dir := t.TempDir()
			started := make(chan struct{})
			wait := SinkFunc[string](func(ctx context.Context, _ Batch[string]) error {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			})
			sink := SinkFunc[string](func(ctx context.Context, batch Batch[string]) error {
				if batch.ID == 1 {
					if deadLetter {
						return ErrPermanent
					}
					return wait(ctx, batch)
				}
				select {
				case <-started:
					return errSink
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			classify := func(f SinkFailure) RetryDecision {
				if errors.Is(f.Err, ErrPermanent) {
					return RetryDecision{Action: DeadLetterBatch}
				}
				if !errors.Is(f.Err, errSink) {
					t.Errorf("classified a cancelled delivery: %v", f.Err)
				}
				return RetryDecision{Action: FailBuffer}
			}
			b := openBuf(t, dir, sink, fast(
				WithFlush(1, 0, time.Hour), WithMaxInFlight(2),
				WithRetry(Backoff{}, 1), WithDeadLetterRetry(Backoff{}, 1),
				WithDeadLetter[string](wait), WithOnSinkError(classify),
			)...)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := b.WriteBatch(ctx, "waiting", "fatal"); err != nil {
				t.Fatal(err)
			}
			if err := b.Close(ctx); !errors.Is(err, errSink) {
				t.Fatalf("Close = %v, want the fatal sink error", err)
			}
			if s := b.Stats(); s.Dropped != 0 || s.DeadLettered != 0 {
				t.Fatalf("cancellation disposed of records: %+v", s)
			}
			up := &recorder{}
			closeBuf(t, openBuf(t, dir, up))
			if got := up.seen(); !slices.Equal(got, []string{"waiting", "fatal"}) {
				t.Fatalf("replayed %v, want both records", got)
			}
		})
	}
}

func TestConcurrentReserveDoesNotSpuriouslyReject(t *testing.T) {
	sink := &recorder{}
	sink.failAll.Store(true)
	b := openBuf(t, t.TempDir(), sink, fast(
		WithCapacity(10, 0),
		WithOnFull(Reject()),
		WithRetry(Backoff{Initial: time.Second, Jitter: 0}, 0),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx := context.Background()
	for i := range 5 {
		if err := b.Write(ctx, fmt.Sprintf("init-%d", i)); err != nil {
			t.Fatal(err)
		}
	}

	// Hammer the buffer with batches of 6 (which never fit in the 5 free slots)
	// while admitting 5 single-record writes that must all succeed.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	six := []string{"a", "b", "c", "d", "e", "f"}
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					_ = b.WriteBatch(ctx, six...)
					if p := b.Stats().PendingRecords; p > 10 {
						t.Errorf("PendingRecords = %d, exceeded capacity 10", p)
					}
				}
			}
		})
	}
	for i := range 5 {
		if err := b.Write(ctx, fmt.Sprintf("fit-%d", i)); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("single write %d spuriously failed with %v while space was available", i, err)
		}
	}
	close(stop)
	wg.Wait()
}

func TestBackoffRespectsMaxOnFirstAttemptAndValidates(t *testing.T) {
	bo := Backoff{Max: 50 * time.Millisecond, Jitter: 0}.withDefaults()
	if got := bo.delay(1); got != 50*time.Millisecond {
		t.Fatalf("Backoff{Max: 50ms}.delay(1) = %v, want 50ms", got)
	}
	if got := (Backoff{Initial: time.Hour, Jitter: 0}).withDefaults().delay(1); got != time.Hour {
		t.Fatalf("Backoff{Initial: 1h}.delay(1) = %v, want 1h", got)
	}
	if got := (Backoff{Initial: 5 * time.Second, Max: time.Second, Jitter: 0}).withDefaults().delay(1); got != time.Second {
		t.Fatalf("Backoff{Initial: 5s, Max: 1s}.delay(1) = %v, want 1s", got)
	}

	for _, tc := range []struct {
		name string
		opt  Option
	}{
		{"negative initial", WithRetry(Backoff{Initial: -time.Millisecond}, 1)},
		{"negative max", WithRetry(Backoff{Max: -time.Millisecond}, 1)},
		{"negative factor", WithRetry(Backoff{Factor: -1}, 1)},
		{"negative jitter", WithRetry(Backoff{Jitter: -0.1}, 1)},
		{"jitter above 1", WithRetry(Backoff{Jitter: 1.5}, 1)},
		{"dlq negative initial", WithDeadLetterRetry(Backoff{Initial: -time.Millisecond}, 1)},
		{"dlq jitter above 1", WithDeadLetterRetry(Backoff{Jitter: 2}, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Open[string](filepath.Join(t.TempDir(), "buf"), &recorder{}, stringCodec{}, tc.opt); !errors.Is(err, ErrInvalidOption) {
				t.Fatalf("Open = %v, want ErrInvalidOption", err)
			}
		})
	}
}

func TestPublicSentinelsErrCorruptAndErrTooLarge(t *testing.T) {
	dir := t.TempDir()
	b := openBuf(t, dir, &recorder{}, fast(WithMaxRecordBytes(32))...)
	err := b.Write(context.Background(), strings.Repeat("x", 64))
	if !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Write above MaxRecordBytes = %v, want ErrTooLarge", err)
	}
	if err := b.Write(context.Background(), strings.Repeat("y", 20)); err != nil {
		t.Fatal(err)
	}
	closeBuf(t, b)

	// Lowering MaxRecordBytes below an existing record must surface ErrTooLarge.
	if _, err := Open[string](dir, &recorder{}, stringCodec{}, fast(WithMaxRecordBytes(8))...); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Open with lowered MaxRecordBytes = %v, want ErrTooLarge", err)
	}

	// Missing head segment must surface public ErrCorrupt.
	dir2 := t.TempDir()
	down := &recorder{}
	down.failAll.Store(true)
	b2 := openBuf(t, dir2, down, fast(WithSegmentBytes(1))...)
	for _, s := range []string{"a", "b"} {
		if err := b2.Write(context.Background(), s); err != nil {
			t.Fatal(err)
		}
	}
	cctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = b2.Close(cctx)
	segs, _ := filepath.Glob(filepath.Join(dir2, "*.log"))
	slices.Sort(segs)
	if err := os.Remove(segs[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := Open[string](dir2, &recorder{}, stringCodec{}, fast()...); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open with missing head segment = %v, want batch.ErrCorrupt", err)
	}
}

func TestBufferRecoversAcrossConsecutiveEmptyGapSegments(t *testing.T) {
	dir := t.TempDir()
	reserve := func(lsn uint64) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "RESERVED"), fmt.Appendf(nil, "%d\n", lsn), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// Write records that do not flush before shutdown (checkpoint remains 0).
	down := &recorder{}
	down.failAll.Store(true)
	b := openBuf(t, dir, down, fast()...)
	for _, s := range []string{"a", "b", "c"} {
		if err := b.Write(context.Background(), s); err != nil {
			t.Fatal(err)
		}
	}
	cctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_ = b.Close(cctx)

	// Two consecutive crash gaps leave an empty middle segment ahead of the active segment.
	reserve(100)
	b2 := openBuf(t, dir, down, fast()...)
	cctx2, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel2()
	_ = b2.Close(cctx2)
	reserve(200)

	up := &recorder{}
	b3 := openBuf(t, dir, up, fast()...)
	defer closeBuf(t, b3)
	// Wait for the old records to drain and truncate Seg1, then write into Seg3.
	fctx, fcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer fcancel()
	if err := b3.Flush(fctx); err != nil {
		t.Fatalf("Flush old records: %v", err)
	}
	time.Sleep(40 * time.Millisecond) // let checkpointer truncate Seg1
	if err := b3.Write(context.Background(), "after-gaps"); err != nil {
		t.Fatalf("Write after gaps: %v", err)
	}
	if err := b3.Flush(fctx); err != nil {
		t.Fatalf("Flush after gaps: %v", err)
	}
	if got, want := up.seen(), []string{"a", "b", "c", "after-gaps"}; !slices.Equal(got, want) {
		t.Fatalf("sink saw %q, want %q", got, want)
	}
}

func TestRetryAfterDelayExtractor(t *testing.T) {
	wrapped := fmt.Errorf("outer: %w", RetryAfter(3*time.Second, errSink))
	d, ok := RetryAfterDelay(wrapped)
	if !ok || d != 3*time.Second {
		t.Fatalf("RetryAfterDelay = (%v, %v), want (3s, true)", d, ok)
	}
	if d, ok := RetryAfterDelay(errSink); ok || d != 0 {
		t.Fatalf("RetryAfterDelay(plain) = (%v, %v), want (0, false)", d, ok)
	}
}
