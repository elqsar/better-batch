package batch

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/elqsar/better-batch/internal/wal"
)

// Errors returned by a Buffer.
var (
	// ErrFull means the buffer is at capacity and the policy chose to reject.
	ErrFull = errors.New("batch: buffer is full")

	// ErrTooLarge means a write is larger than the buffer can ever accept —
	// either exceeding the configured capacity (WithCapacity) or a single
	// record exceeding WithMaxRecordBytes — or Open encountered a stored record
	// above WithMaxRecordBytes. Unlike ErrFull it is permanent: retrying the
	// same write always fails.
	ErrTooLarge = errors.New("batch: write exceeds buffer capacity")

	// ErrCorrupt means Open or the flusher found on-disk log damage or missing
	// segments that cannot be safely skipped without losing durable records.
	ErrCorrupt = errors.New("batch: log is corrupt")

	// ErrClosed means the buffer is closing or closed and accepts no writes.
	ErrClosed = errors.New("batch: buffer is closed")

	// ErrDiskFull means the log could not grow and the policy chose to reject.
	// The buffer stays usable: space returns as the sink drains and segments
	// are truncated.
	ErrDiskFull = errors.New("batch: no space left on device")

	// ErrFailed means the buffer has hit an unrecoverable error and accepts no
	// more writes. Records already written stay durable and replay on the next
	// Open. The cause is wrapped alongside it, and is also reported by
	// Stats().Err.
	ErrFailed = errors.New("batch: buffer has failed")

	// ErrPermanent marks a sink error the buffer should not retry. A sink wraps
	// it when the destination has given a verdict rather than had a problem — a
	// malformed record, a schema violation, a 400 — and the batch goes to the
	// dead-letter sink instead of spending its attempts:
	//
	//	return fmt.Errorf("row exceeds column width: %w", batch.ErrPermanent)
	//
	// Without it a rejected batch retries forever under the default settings,
	// holding its delivery slot and the capacity behind it. A WithOnSinkError
	// handler overrides it, so a caller adapting somebody else's client can
	// classify errors it never wrote.
	ErrPermanent = errors.New("batch: sink rejected the batch permanently")

	// ErrUncertain means the write's context expired while its records were
	// waiting for their commit round. They were staged, so they may still be
	// committed and delivered to the sink; the buffer finishes accounting for
	// them either way. Retrying produces a duplicate, which at-least-once
	// delivery already allows.
	ErrUncertain = errors.New("batch: write outcome uncertain")

	// ErrPanic marks a panic the buffer recovered from code it was calling: a
	// Sink, a Codec's Decode, a WithOnSinkError or WithOnDecodeFailure handler,
	// or an Observer hook. Those run on the buffer's own goroutines, where a panic would take
	// the whole process down and the caller has no frame to recover it in.
	//
	// A panicking sink or handler fails the buffer, as FailBuffer does: nothing
	// is disposed of, and every record still pending replays on the next Open.
	// The error wraps ErrPanic and carries the panic value and stack, so
	// Stats().Err says where it happened. A panicking Observer hook is counted
	// in Stats().ObserverDropped instead, because losing a metric is not a
	// reason to stop the pipeline. A Decode that panics is a record that did
	// not decode: its DecodeFailure.Err matches ErrPanic, and it is dropped or
	// kept as WithOnDecodeFailure decides.
	ErrPanic = errors.New("batch: panicked")

	// ErrInvalidOption means Open was given an option no reading can make
	// sense of: a negative limit, an unknown SyncMode, a record size the log's
	// header cannot describe. Open reports every such option at once, before
	// it touches the directory.
	ErrInvalidOption = errors.New("batch: invalid option")
)

// isDiskFull reports whether an error is the filesystem refusing to grow the
// log for want of room. ENOSPC is the device itself being full; EDQUOT is a
// user or group quota, which is what a network filesystem usually reports
// instead. A caller can do exactly as much about either, and both clear by the
// same route — the flusher draining and persist truncating a segment away — so
// treating only one of them as backpressure would skip the policy, the metric
// and the retry for the other.
func isDiskFull(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT)
}

// Buffer accepts records at high rates, keeps them durably, and hands them to a
// sink in batches. It is safe for concurrent use.
type Buffer[T any] struct {
	dir   string
	log   *wal.Log
	sink  Sink[T]
	dlq   Sink[T]
	codec Codec[T]
	cfg   config

	// obs delivers Observer callbacks off the goroutine that reached the event.
	// It is nil unless WithAsyncObserver asked for it, and is set once in Open
	// and never again, so reading it needs no lock — as with cfg.
	obs *dispatcher

	acks *ackTracker

	// Accounting for the unflushed backlog, which is what capacity limits and
	// the backpressure policy are measured against. capMu serialises reserve so
	// concurrent writers cannot speculatively push counters over a limit and
	// spuriously reject or drop each other.
	capMu          sync.Mutex
	pendingRecords atomic.Int64
	pendingBytes   atomic.Int64
	started        time.Time  // monotonic clock origin for ages
	ages           ageTracker // age of the oldest unflushed record
	sinkFailures   atomic.Int64

	// observerPanics counts synchronous Observer hooks that panicked. The
	// asynchronous dispatcher keeps its own count alongside what it drops.
	observerPanics atomic.Uint64

	// failingBatches counts deliveries that have failed at least once and have
	// not yet resolved. With MaxInFlight above 1 a healthy batch's success must
	// not zero sinkFailures while another batch is still failing: a destination
	// that rejects one batch and takes every other one is exactly the case the
	// counter exists to report, and the successes would otherwise erase it.
	// failMu keeps failingBatches and sinkFailures updates ordered across
	// concurrent deliveries while sinkFailures stays atomic for Stats reads.
	failMu         sync.Mutex
	failingBatches int64

	// floor is the LSN below which records have been abandoned by DropOldest.
	floor atomic.Uint64

	counters struct {
		written, flushed, dropped, deadLettered, retries, diskFull atomic.Uint64
	}

	space    *gate // signalled when the backlog shrinks
	progress *gate // signalled when the low-water mark advances
	floors   *gate // signalled when DropOldest raises the floor

	wake chan struct{} // nudges the flusher
	sem  chan struct{} // bounds concurrent deliveries

	mu      sync.Mutex // guards sealed and the writers WaitGroup
	sealed  bool
	writers sync.WaitGroup

	closing  chan struct{} // writers stop waiting for space
	drainNow chan struct{} // flusher drains what is left and exits
	abort    chan struct{} // deliveries stop retrying
	failed   chan struct{} // closed once when the buffer enters a fatal error
	drained  chan struct{} // closed once the flusher has exited

	deliveries sync.WaitGroup
	cpStop     chan struct{}
	cpDone     chan struct{}

	// deliverCtx is cancelled on fatal failure or when Close gives up waiting.
	deliverCtx    context.Context
	deliverCancel context.CancelFunc

	// closingCtx is cancelled on failure or when Close begins. It reaches a Policy
	// waiting on its ctx: Close waits for every writer, so a policy parked on
	// the writer's own ctx alone would hold the shutdown past its deadline.
	closingCtx    context.Context
	closingCancel context.CancelFunc

	closeOnce sync.Once
	closeErr  error // set inside closeOnce; every Close returns it
	lastCP    atomic.Uint64
	// durableCP is the checkpoint on disk, which can run ahead of lastCP
	// when a truncation fails after the write. Only persist touches it, and
	// persist runs on the checkpointer or after it has stopped.
	durableCP uint64
	fatalErr  atomic.Pointer[error]
	cpErr     atomic.Pointer[error]

	// forceFlush makes the flusher dispatch a partial batch on its next wake,
	// so Flush is not left waiting out the flush interval.
	forceFlush atomic.Bool
}

// Open creates or reopens a buffer in dir. Any records left over from a previous
// run are replayed to the sink before new ones.
func Open[T any](dir string, sink Sink[T], codec Codec[T], opts ...Option) (*Buffer[T], error) {
	if sink == nil {
		return nil, errors.New("batch: sink is nil")
	}
	if codec == nil {
		return nil, errors.New("batch: codec is nil")
	}
	cfg := defaults()
	for _, o := range opts {
		o(&cfg)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	cfg.backoff = cfg.backoff.withDefaults()
	if cfg.dlqBackoff != nil {
		d := cfg.dlqBackoff.withDefaults()
		cfg.dlqBackoff = &d
	}
	cfg.wal.SyncMode, _ = walSyncMode(cfg.syncMode)

	var dlq Sink[T]
	if cfg.deadLetter != nil {
		s, ok := cfg.deadLetter.(Sink[T])
		if !ok {
			return nil, fmt.Errorf("batch: dead-letter sink has type %T, want Sink[T] of the buffer's record type", cfg.deadLetter)
		}
		dlq = s
	}

	log, err := wal.Open(dir, cfg.wal)
	if err != nil {
		return nil, wrapWALError(err)
	}
	checkpoint, err := wal.ReadCheckpoint(dir)
	if err != nil {
		log.Close()
		return nil, err
	}
	// Segments are only ever deleted after a checkpoint covering them is
	// durable, so the first one left must follow something at or below the
	// mark. If it follows something above, the segments holding the LSNs in
	// between were removed without being delivered — by hand, or by a restore
	// that missed files — and starting anyway would skip whatever they held
	// without a word. Recovery cannot tell records from unused numbers in that
	// stretch, so it is left to an operator, as damage is.
	if prev := log.FirstPrevEnd(); prev > checkpoint {
		log.Close()
		return nil, fmt.Errorf("%w: %w: first segment follows LSN %d but the checkpoint is %d: segments holding LSNs %d-%d are missing",
			ErrCorrupt, wal.ErrCorrupt, prev, checkpoint, checkpoint+1, prev)
	}
	persisted := checkpoint
	// The mark has to name a place the log can actually resume from, and it can
	// arrive outside that range from either end.
	//
	// Too high: the checkpoint is always fsynced while SyncNever records are not,
	// so after a machine crash it can point past everything that survived.
	// Starting the flusher above every LSN the log is about to hand out would
	// leave new writes unread until capacity wedged.
	//
	// Too low: records at or below the mark have been delivered and deleted, and
	// asking to read them back gets ErrTruncated rather than a fresh start.
	// Nothing is lost either way — a mark of N means every LSN at or below N was
	// already acked, and nothing below the log's first LSN exists to deliver.
	checkpoint = min(checkpoint, log.DurableLSN())
	if first := log.FirstLSN(); first > 0 {
		checkpoint = max(checkpoint, first-1)
	}
	// Persist a correction in either direction, ordered against the truncate
	// so each step is covered by the mark already on disk.
	//
	// A raised mark is written first: it must cover any empty head segment
	// Truncate removes, or the check above fails the next Open.
	//
	// A lowered mark is written after: if only CHECKPOINT survived and
	// numbering restarted, leaving the old higher mark on disk would skip new,
	// unacknowledged records on the next Open. But everything Truncate removes
	// is at or below both marks, so it can safely go first, and on a full disk
	// it has to: freeing acknowledged segments is what makes room for the
	// checkpoint write. A crash in between leaves the higher mark with a log
	// that starts at or below the lower one, which the next Open corrects the
	// same way.
	if checkpoint > persisted {
		if err := wal.WriteCheckpoint(dir, checkpoint); err != nil {
			log.Close()
			return nil, err
		}
	}
	// Everything at or below the checkpoint is already downstream.
	if err := log.Truncate(checkpoint + 1); err != nil {
		log.Close()
		return nil, err
	}
	if checkpoint < persisted {
		if err := wal.WriteCheckpoint(dir, checkpoint); err != nil {
			log.Close()
			return nil, err
		}
	}

	b := &Buffer[T]{
		dir:      dir,
		log:      log,
		sink:     sink,
		dlq:      dlq,
		codec:    codec,
		cfg:      cfg,
		started:  time.Now(),
		acks:     newAckTracker(checkpoint),
		space:    newGate(),
		progress: newGate(),
		floors:   newGate(),
		wake:     make(chan struct{}, 1),
		sem:      make(chan struct{}, cfg.maxInFlight),
		closing:  make(chan struct{}),
		drainNow: make(chan struct{}),
		abort:    make(chan struct{}),
		failed:   make(chan struct{}),
		drained:  make(chan struct{}),
		cpStop:   make(chan struct{}),
		cpDone:   make(chan struct{}),
	}
	b.deliverCtx, b.deliverCancel = context.WithCancel(context.Background())
	b.closingCtx, b.closingCancel = context.WithCancel(context.Background())
	b.lastCP.Store(checkpoint)
	b.durableCP = checkpoint
	b.floor.Store(checkpoint + 1)

	// Capacity limits have to account for a backlog inherited from the previous
	// run, or a restart would admit a second bufferful on top of it.
	if err := b.countBacklog(checkpoint + 1); err != nil {
		log.Close()
		return nil, err
	}

	// Started only once Open cannot fail any more, so no error path has to
	// remember to stop it.
	if cfg.observerQueue > 0 {
		b.obs = newDispatcher(cfg.observerQueue)
	}

	go b.flusher(checkpoint + 1)
	go b.checkpointer()
	return b, nil
}

func (b *Buffer[T]) countBacklog(from uint64) error {
	r, err := b.log.NewReader(from)
	if err != nil {
		if errors.Is(err, wal.ErrTruncated) {
			return nil
		}
		return err
	}
	defer r.Close()
	var records, bytes int64
	var last uint64
	for {
		lsn, payload, err := r.Next()
		if errors.Is(err, wal.ErrNoData) {
			break
		}
		if err != nil {
			return err
		}
		last = lsn
		records++
		bytes += int64(len(payload))
	}
	b.pendingRecords.Store(records)
	b.pendingBytes.Store(bytes)
	if records > 0 {
		// The true write times predate this process; dating the inherited
		// backlog from Open is the conservative choice available.
		b.ages.note(last, b.now())
	}
	return nil
}

// Write appends a single record. It returns once the record is durable, or once
// the backpressure policy has decided what to do about a full buffer.
func (b *Buffer[T]) Write(ctx context.Context, v T) error {
	return b.WriteBatch(ctx, v)
}

// WriteBatch appends several records under one commit round and one capacity
// decision. It is the fast path: the cost of durability is dominated by the
// fsync, so the more records share one, the higher the throughput.
//
// Either all of the records are accepted or none are.
//
// A batch larger than the whole configured capacity fails immediately with
// ErrTooLarge, whatever the policy: no amount of draining could admit it.
//
// A ctx that is already done when WriteBatch is called fails it with the
// context's own error, and nothing is written. If ctx expires later — after the
// records have been staged but before their commit round finishes — WriteBatch
// returns ErrUncertain wrapping the context error: the records may still be
// committed and delivered. The buffer settles its own accounting either way, so
// the caller's only decision is whether to retry and accept a possible
// duplicate.
func (b *Buffer[T]) WriteBatch(ctx context.Context, vs ...T) error {
	if len(vs) == 0 {
		return nil
	}
	if err := b.enter(); err != nil {
		return err
	}
	defer b.writers.Done()

	// Asked before anything is reserved or staged. Past this point the records
	// can land even though the caller has given up, which is ErrUncertain's
	// business; a caller who had already given up must not get that answer,
	// or a write it abandoned before making it.
	if err := ctx.Err(); err != nil {
		return err
	}

	var enc []byte
	ends := make([]int, len(vs))
	for i, v := range vs {
		start := len(enc)
		var err error
		enc, err = b.codec.Encode(enc, v)
		if err != nil {
			return fmt.Errorf("batch: encode record %d: %w", i, err)
		}
		if len(enc)-start > b.log.MaxRecordBytes() {
			return wrapWALError(wal.ErrRecordTooLarge)
		}
		ends[i] = len(enc)
	}
	payloads := make([][]byte, len(vs))
	start := 0
	for i, end := range ends {
		payloads[i] = enc[start:end]
		start = end
	}

	n, size := int64(len(vs)), int64(len(enc))
	if err := b.fits(n, size); err != nil {
		return err
	}
	// One clock for the whole call, so a policy sees how long this write has
	// been trying whether it was parked on capacity or on a full disk.
	began := time.Now()
	var pc policyCtx
	defer pc.release()
	for attempt := 1; ; attempt++ {
		admitted, err := b.admit(ctx, &pc, n, size, began)
		if err != nil || !admitted {
			return err
		}
		c, err := b.log.AppendBatchAsync(payloads)
		if err == nil {
			switch err = b.log.Await(ctx, c); {
			case err == nil:
				b.accept(c.Last, n, size)
				return nil
			case errors.Is(err, wal.ErrPending):
				// ctx expired with the commit round still in flight. The records
				// are staged and will very likely land, so the reservation stays
				// put and a settler finishes the accounting once the round
				// completes.
				b.settle(c, n, size)
				return fmt.Errorf("%w: %w", ErrUncertain, err)
			}
		}
		// Both halves can fail on a full disk. Committing obviously can; staging
		// can too, because claiming a block of LSNs writes them down first, and
		// the very first write to a directory does that. Either way the log has
		// rolled back to a state where retrying is safe.
		b.release(n, size)
		if errors.Is(err, wal.ErrBroken) {
			// A failed commit whose rollback also failed. The log will never
			// accept anything again, but the error still carries the ENOSPC
			// that started it — so this has to be asked before isDiskFull,
			// which would otherwise park the writer on space that is never
			// coming back. Records already written stay durable and replay on
			// the next Open, which truncates the fragment away as a torn tail.
			b.fail(fmt.Errorf("batch: append: %w", err))
			return b.failure()
		}
		if errors.Is(err, wal.ErrRecordTooLarge) {
			return fmt.Errorf("%w: %w", ErrTooLarge, err)
		}
		if !isDiskFull(err) {
			return fmt.Errorf("batch: append: %w", err)
		}
		// The filesystem is the limit, not the configured capacity. A failed
		// commit is rolled back by the log, so retrying is safe once the
		// flusher has drained enough to truncate a segment away.
		retry, err := b.onDiskFull(ctx, &pc, n, size, attempt, began)
		if err != nil || !retry {
			return err
		}
	}
}

// onDiskFull runs the backpressure policy for a write the log had no room for.
func (b *Buffer[T]) onDiskFull(ctx context.Context, pc *policyCtx, n, size int64, attempt int, began time.Time) (bool, error) {
	if err := b.failure(); err != nil {
		return false, err
	}
	b.counters.diskFull.Add(1)

	// Take the gate before deciding, so space freed while the policy runs
	// cannot be missed.
	waiting := b.space.wait()
	st := b.state(attempt, time.Since(began))
	st.DiskFull = true

	decision, err := b.decide(ctx, pc, st)
	if err != nil {
		return false, err
	}

	switch decision {
	case DecisionReject:
		return false, ErrDiskFull
	case DecisionDropNewest:
		b.dropped(int(n), ReasonPolicy)
		return false, nil
	case DecisionDropOldest:
		b.dropOldest(n, size)
	}
	b.nudge()

	// Space can also come back from outside this process, so the wait is
	// bounded rather than relying only on the flusher's own progress.
	timer := time.NewTimer(diskFullRetryInterval)
	defer timer.Stop()
	select {
	case <-waiting:
	case <-timer.C:
	case <-b.failed:
		return false, b.failure()
	case <-ctx.Done():
		return false, ctx.Err()
	case <-b.closing:
		return false, ErrClosed
	}
	return true, nil
}

// diskFullRetryInterval bounds how long a writer parked on a full disk waits
// before trying the log again.
const diskFullRetryInterval = 100 * time.Millisecond

// blockRetryFloor and blockRetryInterval bound how long a blocked writer waits
// before its policy is consulted again. The wait starts at the floor and
// doubles up to the interval: short enough that a brief grace period is still
// honoured, long enough that a writer parked on a dead sink costs nothing.
const (
	blockRetryFloor    = time.Millisecond
	blockRetryInterval = 100 * time.Millisecond
)

// enter registers a writer, unless the buffer has been sealed by Close or has
// failed. A failed buffer never drains, so a write it accepted would sit in the
// log behind a flusher that has stopped, and under the default Block policy the
// writer after it would park for good with nothing to say why.
func (b *Buffer[T]) enter() error {
	if err := b.failure(); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sealed {
		return ErrClosed
	}
	b.writers.Add(1)
	return nil
}

// failure reports the buffer's fatal error as something a caller can test for,
// keeping the cause attached to it.
func (b *Buffer[T]) failure() error {
	if err := b.err(); err != nil {
		return fmt.Errorf("%w: %w", ErrFailed, err)
	}
	return nil
}

// fits reports a write no amount of draining can admit. Capacity bounds the
// whole backlog, so a batch above it fails reserve even against an empty
// buffer: under Block the writer would wait for space that cannot exist, and
// under DropOldest it would shed the entire backlog and still not fit.
func (b *Buffer[T]) fits(n, size int64) error {
	switch {
	case b.cfg.maxRecords > 0 && n > b.cfg.maxRecords:
		return fmt.Errorf("%w: %d records, capacity is %d", ErrTooLarge, n, b.cfg.maxRecords)
	case b.cfg.maxBytes > 0 && size > b.cfg.maxBytes:
		return fmt.Errorf("%w: %d bytes, capacity is %d", ErrTooLarge, size, b.cfg.maxBytes)
	}
	return nil
}

// reserve takes capacity if it is available, all or nothing.
func (b *Buffer[T]) reserve(n, size int64) bool {
	b.capMu.Lock()
	defer b.capMu.Unlock()
	records := b.pendingRecords.Load() + n
	bytes := b.pendingBytes.Load() + size
	if (b.cfg.maxRecords > 0 && records > b.cfg.maxRecords) ||
		(b.cfg.maxBytes > 0 && bytes > b.cfg.maxBytes) {
		return false
	}
	b.pendingRecords.Add(n)
	b.pendingBytes.Add(size)
	return true
}

// accept records a batch that reached the log as LSNs up to last. Its capacity
// was reserved before the append and stays held until the flusher delivers the
// records.
func (b *Buffer[T]) accept(last uint64, n, size int64) {
	// Note the age before the observer callback: the records are durable, so
	// the flusher may already be delivering them, and OnWrite is the caller's
	// code and free to take as long as it likes.
	b.ages.note(last, b.now())
	b.wrote(int(n), int(size))
	b.nudge()
}

// settle finishes the accounting for records whose writer stopped waiting for
// the commit round. Their fate is still decided by the log, so somebody has to
// observe it: without this the reservation is either leaked when the round is
// rolled back, or released twice when it succeeds and the flusher delivers.
//
// The caller still holds its own writers slot, so taking another before
// releasing that one keeps the counter above zero and makes Close wait for the
// outcome. The wait is bounded by one commit round.
func (b *Buffer[T]) settle(c wal.Commit, n, size int64) {
	b.writers.Go(func() {
		if err := b.log.Await(context.Background(), c); err != nil {
			b.release(n, size) // rolled back: the records never existed
			if errors.Is(err, wal.ErrBroken) {
				b.fail(fmt.Errorf("batch: append: %w", err))
			}
			return
		}
		b.accept(c.Last, n, size)
	})
}

func (b *Buffer[T]) release(n, size int64) {
	b.pendingRecords.Add(-n)
	b.pendingBytes.Add(-size)
	b.space.signal()
}

// admit applies the backpressure policy until the write fits, is refused, or is
// dropped. A false first return with a nil error means the policy dropped it.
func (b *Buffer[T]) admit(ctx context.Context, pc *policyCtx, n, size int64, began time.Time) (bool, error) {
	wait := blockRetryFloor
	for attempt := 1; ; attempt++ {
		// Check failure, cancellation and shutdown before reserving so a writer
		// that woke on a race with ctx.Done, Close or a fatal error does not
		// admit and stage records it should reject.
		if err := b.failure(); err != nil {
			return false, err
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		select {
		case <-b.closing:
			return false, ErrClosed
		default:
		}
		// Take the gate before testing capacity, so a release that happens
		// between the test and the wait cannot be missed.
		waiting := b.space.wait()
		if b.reserve(n, size) {
			return true, nil
		}

		st := b.state(attempt, time.Since(began))
		decision, err := b.decide(ctx, pc, st)
		if err != nil {
			return false, err
		}

		switch decision {
		case DecisionReject:
			return false, ErrFull
		case DecisionDropNewest:
			b.dropped(int(n), ReasonPolicy)
			return false, nil
		case DecisionDropOldest:
			b.dropOldest(n, size)
		}

		// The wait is bounded, not just gated on capacity coming back: a policy
		// that blocks for a while and then sheds is only asked again when this
		// loop wakes, and a sink that has stopped acknowledging anything
		// releases nothing to wake it with.
		timer := time.NewTimer(wait)
		select {
		case <-waiting:
		case <-timer.C:
		case <-b.failed:
			timer.Stop()
			return false, b.failure()
		case <-ctx.Done():
			timer.Stop()
			return false, ctx.Err()
		case <-b.closing:
			timer.Stop()
			return false, ErrClosed
		}
		timer.Stop()
		wait = min(2*wait, blockRetryInterval)
	}
}

// decide consults the policy about a write that does not fit.
//
// A Close that began while the policy was deciding outranks whatever it
// decided: the policy was most likely released by the cancelled ctx rather
// than by thinking it over, and shedding the backlog on the way out of a
// shutdown is not something anybody asked for.
func (b *Buffer[T]) decide(ctx context.Context, pc *policyCtx, st State) (Decision, error) {
	decision := b.cfg.policy.OnFull(pc.get(ctx, b.closingCtx), st)
	b.observeBackpressure(st, decision)
	if err := b.failure(); err != nil {
		return decision, err
	}
	select {
	case <-b.closing:
		return decision, ErrClosed
	default:
		return decision, nil
	}
}

// policyCtx is the ctx a Policy is handed: the writer's own, cancelled as well
// when Close begins. It is built on first use, because most writes never
// consult the policy and should not pay for a context they do not need.
type policyCtx struct {
	ctx  context.Context
	stop func()
}

func (p *policyCtx) get(ctx, closing context.Context) context.Context {
	if p.ctx == nil {
		c, cancel := context.WithCancel(ctx)
		unhook := context.AfterFunc(closing, cancel)
		p.ctx = c
		p.stop = func() { unhook(); cancel() }
	}
	return p.ctx
}

func (p *policyCtx) release() {
	if p.stop != nil {
		p.stop()
	}
}

// dropOldest abandons the head of the backlog to make room for a new write.
//
// Records still sitting in the log are dropped one by one as the flusher reads
// past them. A batch already in flight can only be dropped whole, because it has
// been handed to the sink as a unit — so under a failing sink this can discard
// more than strictly necessary. That is the trade DropOldest exists to make.
func (b *Buffer[T]) dropOldest(n, size int64) {
	// Reservations include writes still staged for commit. A rollback gives
	// their LSNs back, so a floor past the committed tail could discard a
	// later write that reuses one of those numbers.
	durable := b.log.DurableLSN()
	records := b.pendingRecords.Load()
	if records <= 0 {
		return
	}
	avg := max(b.pendingBytes.Load()/records, 1)
	// Free room for this write plus headroom, so a stream of writes against a
	// dead sink does not re-enter the policy for every single record.
	//
	// Counting LSNs off from the mark works because the flusher acknowledges
	// stretches that carry no record as soon as it reaches them: the mark is
	// always just below the oldest record still pending, and the records above
	// it are consecutive.
	want := min(max(n+n/4+1, size/avg), records)
	b.raiseFloor(min(b.acks.mark()+uint64(want), durable) + 1)
	b.nudge()
}

// raiseFloor moves the drop floor forward, never back: concurrent writers may
// each compute a floor, and the highest has to win.
func (b *Buffer[T]) raiseFloor(to uint64) {
	for {
		cur := b.floor.Load()
		if to <= cur {
			return
		}
		if b.floor.CompareAndSwap(cur, to) {
			// A delivery sitting out its backoff may now be below the floor,
			// and it is the only one that can hand that capacity back.
			b.floors.signal()
			return
		}
	}
}

func (b *Buffer[T]) now() int64 { return int64(time.Since(b.started)) }

func wrapWALError(err error) error {
	switch {
	case errors.Is(err, wal.ErrCorrupt):
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	case errors.Is(err, wal.ErrRecordTooLarge):
		return fmt.Errorf("%w: %w", ErrTooLarge, err)
	default:
		return err
	}
}

func (b *Buffer[T]) state(attempt int, waited time.Duration) State {
	age := b.ages.oldest(b.now())
	return State{
		Records:      b.pendingRecords.Load(),
		Bytes:        b.pendingBytes.Load(),
		MaxRecords:   b.cfg.maxRecords,
		MaxBytes:     b.cfg.maxBytes,
		OldestAge:    age,
		SinkFailures: b.sinkFailures.Load(),
		Attempt:      attempt,
		Waited:       waited,
	}
}

func (b *Buffer[T]) nudge() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}
