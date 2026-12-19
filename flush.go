package batch

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/elqsar/better-batch/internal/wal"
)

// pending is a batch under construction, together with the LSN range it will
// acknowledge. The range covers skipped records too, so the low-water mark
// cannot stall behind a record that was dropped rather than delivered.
type pending[T any] struct {
	records   []T
	id        uint64 // LSN of the first record actually in the batch
	rangeFrom uint64
	rangeTo   uint64
	count     int64
	bytes     int64

	// skipCount and skipBytes are the records inside the range that will not be
	// delivered. They are counted apart from count and bytes, which describe the
	// batch itself, but their capacity comes back with the rest of the range:
	// until it is acknowledged they are still in the log.
	skipCount int64
	skipBytes int64
}

// flusher reads the log, assembles batches, and hands them to the sink.
func (b *Buffer[T]) flusher(from uint64) {
	defer close(b.drained)

	r, err := b.log.NewReader(from)
	if err != nil {
		b.fail(fmt.Errorf("batch: open log reader: %w", err))
		return
	}
	defer r.Close()

	ticker := time.NewTicker(b.cfg.flushInterval)
	defer ticker.Stop()

	var (
		records   []T
		sizes     []int64 // encoded bytes per record, for trimming a prefix
		id        uint64
		wantLSN   uint64 // the LSN that would extend the batch being filled
		rangeFrom = from
		rangeTo   = from - 1
		nbytes    int64
		skipCount int64 // records inside the range that will not be delivered
		skipBytes int64
		expired   bool
		draining  bool
		cut       bool // a discontinuity ends this batch early

		// A record read across a discontinuity belongs to the next batch, so it
		// is held over rather than re-read.
		held     T
		heldLSN  uint64
		heldSize int64
		hasHeld  bool
	)

	// startBatch opens a batch at lsn, first acknowledging the stretch in front
	// of it. Those LSNs carry no record — they were dropped, or they are the gap
	// recovery left — so nothing is lost by handling them now, and waiting would
	// leave the low-water mark parked below a stretch that will never be
	// delivered. That mark is what DropOldest measures the backlog from.
	startBatch := func(lsn uint64) {
		if lsn > rangeFrom {
			b.complete(rangeFrom, lsn-1, skipCount, skipBytes)
			rangeFrom = lsn
			skipCount, skipBytes = 0, 0
		}
		id, wantLSN = lsn, lsn
	}

	for {
		// A delivery can fail the buffer too, now that a sink error can be
		// classified FailBuffer, and it does so from its own goroutine. Without
		// this the flusher would carry on feeding batches to a destination that
		// has already been judged hopeless, one rejected call at a time. What
		// has been read stays unacknowledged, so the next Open replays it.
		if b.err() != nil {
			return
		}
		if hasHeld && len(records) == 0 {
			startBatch(heldLSN)
			records = append(records, held)
			sizes = append(sizes, heldSize)
			wantLSN = heldLSN + 1
			nbytes += heldSize
			rangeTo = heldLSN
			hasHeld = false
		}

		for !cut && len(records) < b.cfg.flushRecords && nbytes < int64(b.cfg.flushBytes) {
			lsn, payload, err := r.Next()
			if errors.Is(err, wal.ErrNoData) {
				break
			}
			if err != nil {
				b.fail(fmt.Errorf("batch: read log: %w", wrapWALError(err)))
				return
			}
			size := int64(len(payload))

			var v T
			skip := false
			if lsn < b.floor.Load() {
				b.dropped(1, ReasonPolicy)
				skip = true
			} else if decoded, derr := b.decode(payload); derr != nil {
				// A record that will not decode can never be delivered by this
				// codec. Dropping it keeps the pipeline moving; the handler can
				// ask to stop instead and keep it for a codec that understands
				// it, which is what a codec changed between runs needs.
				if action, herr := b.decodeFailure(lsn, payload, derr); action == StopBuffer {
					// A delivery retrying forever may hold the only slot.
					// Leave any partial batch for replay instead of waiting
					// for that slot before publishing the failure.
					b.fail(fmt.Errorf("batch: decode record %d: %w", lsn, cmp.Or(herr, derr)))
					if len(records) == 0 && rangeTo >= rangeFrom {
						b.complete(rangeFrom, rangeTo, skipCount, skipBytes)
					}
					return
				}
				b.dropped(1, ReasonDecode)
				skip = true
			} else {
				v = decoded
			}

			// A batch holds consecutive records, so that a sink can derive a
			// per-record idempotency key from Batch.ID plus the record's index.
			// A dropped record, or a gap left behind by recovery, therefore ends
			// the batch rather than opening a hole in it.
			if skip {
				// The range still covers what was dropped, and so does its
				// capacity: the record stays in the log until the range is
				// acknowledged, however little anyone wants it now.
				rangeTo = lsn
				skipCount++
				skipBytes += size
				cut = len(records) > 0
				continue
			}
			if len(records) == 0 {
				startBatch(lsn)
			}
			if lsn != wantLSN {
				held, heldLSN, heldSize, hasHeld = v, lsn, size, true
				cut = true
				continue
			}
			records = append(records, v)
			sizes = append(sizes, size)
			wantLSN++
			nbytes += size
			rangeTo = lsn
		}

		// Until dispatch, the records are still ours to split. startBatch
		// already acknowledged any gap before id. A trailing skip, if any,
		// stays with the suffix and its acknowledgement range.
		if floor := b.floor.Load(); len(records) > 0 && id < floor {
			n := int(min(floor-id, uint64(len(records))))
			var freed int64
			for _, size := range sizes[:n] {
				freed += size
			}
			b.dropped(n, ReasonPolicy)
			id += uint64(n)
			b.complete(rangeFrom, id-1, int64(n), freed)
			rangeFrom = id
			nbytes -= freed
			clear(records[:n])
			records, sizes = records[n:], sizes[n:]
			if len(records) == 0 {
				expired, cut = false, false
			}
			continue // a previously full batch may now have room for more
		}

		// Flush wants everything out now; treat the interval as elapsed rather
		// than leaving a partial batch to wait out the ticker.
		if b.forceFlush.Swap(false) {
			expired = true
		}

		full := len(records) >= b.cfg.flushRecords || nbytes >= int64(b.cfg.flushBytes)
		if len(records) > 0 && (full || expired || draining || cut) {
			select {
			case b.sem <- struct{}{}:
			case <-b.failed:
				return
			case <-b.abort:
				return
			}
			// A delivery may have failed or the floor moved while we waited.
			if b.aborting() {
				<-b.sem
				return
			}
			if id < b.floor.Load() {
				<-b.sem
				continue // trim before handing the batch to the sink
			}
			b.dispatch(pending[T]{
				records:   records,
				id:        id,
				rangeFrom: rangeFrom,
				rangeTo:   rangeTo,
				count:     int64(len(records)),
				bytes:     nbytes,
				skipCount: skipCount,
				skipBytes: skipBytes,
			})
			records, sizes = records[:0], sizes[:0]
			nbytes, expired, cut = 0, false, false
			rangeFrom = rangeTo + 1
			skipCount, skipBytes = 0, 0
			continue
		}

		if len(records) == 0 && rangeTo >= rangeFrom {
			// The whole range was skipped. Acknowledge it directly.
			b.complete(rangeFrom, rangeTo, skipCount, skipBytes)
			rangeFrom = rangeTo + 1
			skipCount, skipBytes = 0, 0
			cut = false
			continue
		}

		if draining && len(records) == 0 {
			return
		}

		select {
		case <-b.wake:
		case <-ticker.C:
			expired = true
		case <-b.drainNow:
			draining = true
		case <-b.failed:
			return
		case <-b.abort:
			// Close gave up waiting and is about to close the log, so the
			// flusher must stop touching it.
			return
		}
	}
}

// dispatch hands a batch and its acquired delivery slot to a goroutine.
func (b *Buffer[T]) dispatch(p pending[T]) {
	// The flusher reuses its slice, so the batch handed to the sink is a copy.
	batch := Batch[T]{ID: p.id, LogID: b.log.ID(), Records: slices.Clone(p.records)}
	p.records = nil

	b.deliveries.Go(func() {
		defer func() { <-b.sem }()
		b.deliver(batch, p)
	})
}

func (b *Buffer[T]) deliver(batch Batch[T], p pending[T]) {
	// failing records whether this batch is counted in failingBatches. Every
	// way out of the delivery has to give the count back — success, a verdict,
	// exhausted retries, a raised floor, a shutdown — and deadLetter runs
	// inside this call, so the release is deferred rather than repeated.
	failing := false
	defer func() {
		if failing {
			b.failMu.Lock()
			b.failingBatches--
			b.failMu.Unlock()
		}
	}()

	for attempt := 1; ; attempt++ {
		if b.aborting() {
			return
		}
		// The floor is compared against the first record, not against rangeFrom:
		// the range also covers LSNs that carry no record — skipped ones, and
		// the gap recovery leaves — and a floor raised into those would abandon
		// a batch whose records are all above it.
		if p.id < b.floor.Load() {
			// DropOldest cut into this batch while it was in flight. It can
			// only be abandoned whole, which also frees the delivery slot the
			// flusher may be waiting on.
			b.dropped(int(p.count), ReasonPolicy)
			b.completeRange(p)
			return
		}
		batch.Attempt = attempt
		started := time.Now()
		var err error
		if perr := protect(func() { err = b.sink.Flush(b.deliverCtx, batch) }); perr != nil {
			b.sinkPanicked(batch, p, attempt, false, started, perr)
			return
		}
		// Both Close and fail publish the stop before cancelling delivery.
		// Never classify a cancellation caused by either one.
		var d RetryDecision
		if !b.aborting() {
			d = b.classify(SinkFailure{
				ID:      batch.ID,
				Records: int(p.count),
				Bytes:   int(p.bytes),
				Attempt: attempt,
				Err:     err,
			})
		}
		b.observeFlush(FlushInfo{
			ID:       batch.ID,
			Records:  int(p.count),
			Bytes:    int(p.bytes),
			Attempt:  attempt,
			Action:   d.Action,
			Duration: time.Since(started),
			Err:      err,
		})
		if err == nil {
			// Leave the failing set and reset sinkFailures atomically relative
			// to concurrent failing deliveries, so a healthy batch's success
			// cannot erase a failure another batch just recorded.
			b.failMu.Lock()
			if failing {
				b.failingBatches--
				failing = false
			}
			if b.failingBatches == 0 {
				b.sinkFailures.Store(0)
			}
			b.failMu.Unlock()
			b.counters.flushed.Add(uint64(p.count))
			b.completeRange(p)
			return
		}
		b.failMu.Lock()
		if !failing {
			failing = true
			b.failingBatches++
		}
		b.sinkFailures.Add(1)
		b.failMu.Unlock()
		b.counters.retries.Add(1)

		if b.aborting() {
			// Leave the range for replay even on the last allowed attempt.
			return
		}

		switch d.Action {
		case DeadLetterBatch:
			// The destination has given a verdict. Spending the remaining
			// attempts would only collect it again, while the batch holds its
			// delivery slot and the capacity behind it.
			b.deadLetter(batch, p)
			return
		case FailBuffer:
			// The batch is fine and the destination is not, so nothing is
			// disposed of: the range stays unacknowledged and the next Open
			// delivers it.
			b.fail(fmt.Errorf("batch: sink rejected batch %d: %w", batch.ID, err))
			return
		}

		if b.cfg.maxAttempts > 0 && attempt >= b.cfg.maxAttempts {
			b.deadLetter(batch, p)
			return
		}
		if !b.awaitRetry(p, b.retryDelay(d, b.cfg.backoff, attempt)) {
			return // unacknowledged, so the batch is replayed after restart
		}
	}
}

// classify decides what to do about a batch the sink refused. Without a handler
// it reads the error itself, so a sink that wraps ErrPermanent or RetryAfter is
// understood with nothing configured.
//
// A nil error is classified too, so that the caller has one value to report to
// the observer either way; every branch leaves it as the zero RetryBatch, which
// the success path ignores.
func (b *Buffer[T]) classify(f SinkFailure) RetryDecision {
	if f.Err == nil {
		return RetryDecision{}
	}
	if h := b.cfg.onSinkError; h != nil {
		var d RetryDecision
		if perr := protect(func() { d = h(f) }); perr != nil {
			// The handler never gave a verdict, so nothing may be disposed of
			// on its behalf: stop with the batch kept, as FailBuffer does.
			b.fail(fmt.Errorf("batch: WithOnSinkError handler on batch %d: %w", f.ID, perr))
			return RetryDecision{Action: FailBuffer}
		}
		return d
	}
	if errors.Is(f.Err, ErrPermanent) {
		return RetryDecision{Action: DeadLetterBatch}
	}
	if d, ok := RetryAfterDelay(f.Err); ok {
		return RetryDecision{After: d}
	}
	return RetryDecision{}
}

// retryDelay resolves how long to wait before the next attempt: what the sink
// asked for, or the configured ladder when it asked for nothing.
func (b *Buffer[T]) retryDelay(d RetryDecision, bo Backoff, attempt int) time.Duration {
	if d.Action == RetryBatch && d.After > 0 {
		return d.After
	}
	return bo.delay(attempt)
}

// awaitRetry waits out delay before the next attempt on p. It returns false
// when the buffer is aborting and the caller must stop without disposing of the
// batch.
//
// The delay arrives resolved rather than as a ladder and an attempt number,
// because a sink that has said when to come back overrides the ladder, and
// working that out in one place keeps the two retry loops honest.
//
// The wait also ends when DropOldest raises the floor over the batch: a writer
// is waiting for the capacity the batch holds, and only the caller's own floor
// check can give it back. Waiting out a retry delay first would leave a policy
// that exists never to block blocking for as long as the backoff has grown.
func (b *Buffer[T]) awaitRetry(p pending[T], delay time.Duration) bool {
	if b.err() != nil {
		return false
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		// Take the gate before reading the floor, so a raise between the two
		// cannot be missed.
		shed := b.floors.wait()
		if p.id < b.floor.Load() {
			return true
		}
		select {
		case <-timer.C:
			return true
		case <-shed:
		case <-b.failed:
			return false
		case <-b.abort:
			return false
		}
	}
}

// deadLetter hands a batch that exhausted its retries to the dead-letter sink,
// retrying that sink in turn. The dead-letter sink is where records go to
// survive, so a single transient failure must not be the end of them — but it
// is bounded by default, because a dead-letter sink that is also down must not
// wedge the pipeline behind it.
func (b *Buffer[T]) deadLetter(batch Batch[T], p pending[T]) {
	if b.dlq == nil {
		b.dropped(int(p.count), ReasonRetriesExhausted)
		b.completeRange(p)
		return
	}
	bo := b.cfg.deadLetterBackoff()
	for attempt := 1; ; attempt++ {
		if b.aborting() {
			return
		}
		if p.id < b.floor.Load() {
			// DropOldest cut into this batch while it was waiting on the
			// dead-letter sink. Abandoning it whole is what frees the capacity
			// a writer is parked on.
			b.dropped(int(p.count), ReasonPolicy)
			b.completeRange(p)
			return
		}
		batch.Attempt = attempt
		started := time.Now()
		var err error
		if perr := protect(func() { err = b.dlq.Flush(b.deliverCtx, batch) }); perr != nil {
			b.sinkPanicked(batch, p, attempt, true, started, perr)
			return
		}
		var d RetryDecision
		if !b.aborting() { // as in deliver: shutdown errors are not classified
			d = b.classify(SinkFailure{
				ID:         batch.ID,
				Records:    int(p.count),
				Bytes:      int(p.bytes),
				Attempt:    attempt,
				DeadLetter: true,
				Err:        err,
			})
		}
		b.observeFlush(FlushInfo{
			ID:         batch.ID,
			Records:    int(p.count),
			Bytes:      int(p.bytes),
			Attempt:    attempt,
			DeadLetter: true,
			Action:     d.Action,
			Duration:   time.Since(started),
			Err:        err,
		})
		if err == nil {
			b.deadLettered(int(p.count))
			b.completeRange(p)
			return
		}
		b.counters.retries.Add(1)

		if b.aborting() {
			// The dead-letter sink was cancelled by the shutdown, exactly as the
			// primary one can be. The records have reached neither, so they are
			// not dead letters yet: leave the range unacknowledged and let the
			// next open replay it. As in deliver, any classification is
			// discarded.
			return
		}

		switch d.Action {
		case DeadLetterBatch:
			// This is the dead-letter sink, so there is nowhere further to send
			// the batch: refusing it permanently means giving up now rather
			// than working through the attempts to the same end.
			b.dropped(int(p.count), ReasonRetriesExhausted)
			b.completeRange(p)
			return
		case FailBuffer:
			b.fail(fmt.Errorf("batch: dead-letter sink rejected batch %d: %w", batch.ID, err))
			return // unacknowledged, so the batch replays on the next Open
		}

		if b.cfg.dlqAttempts > 0 && attempt >= b.cfg.dlqAttempts {
			// There is nothing left to try. Counting it beats blocking the
			// pipeline on a dead-letter sink that is also down.
			b.dropped(int(p.count), ReasonRetriesExhausted)
			b.completeRange(p)
			return
		}
		if !b.awaitRetry(p, b.retryDelay(d, bo, attempt)) {
			return // aborting: unacknowledged, so the batch replays after restart
		}
	}
}

// sinkPanicked handles a sink that panicked instead of answering. A panic is
// almost always a bug that recurs on every call, so retrying would only loop
// on it; disposing of the batch would lose records to a bug that a fixed build
// delivers. The buffer fails with the range unacknowledged, exactly as
// FailBuffer leaves it, and the next Open replays it.
func (b *Buffer[T]) sinkPanicked(batch Batch[T], p pending[T], attempt int, deadLetter bool, started time.Time, perr error) {
	b.observeFlush(FlushInfo{
		ID:         batch.ID,
		Records:    int(p.count),
		Bytes:      int(p.bytes),
		Attempt:    attempt,
		DeadLetter: deadLetter,
		Action:     FailBuffer,
		Duration:   time.Since(started),
		Err:        perr,
	})
	which := "sink"
	if deadLetter {
		which = "dead-letter sink"
	}
	b.fail(fmt.Errorf("batch: %s on batch %d: %w", which, batch.ID, perr))
}

// decode runs the codec on the flusher's goroutine, where a panic has no frame
// of the caller's to be recovered in. A codec that panics on a payload is a
// codec that could not decode it, so the panic becomes the decode error and the
// record goes where any undecodable record goes: WithOnDecodeFailure decides,
// and StopBuffer keeps it for a codec that is fixed.
func (b *Buffer[T]) decode(payload []byte) (v T, err error) {
	if perr := protect(func() { v, err = b.codec.Decode(payload) }); perr != nil {
		var zero T
		return zero, fmt.Errorf("codec: %w", perr)
	}
	return v, err
}

// decodeFailure asks the configured handler what to do about a record the codec
// refused. Without one, the record is dropped, which is what the buffer has
// always done. A handler that panics answers StopBuffer, and the returned error
// says why.
func (b *Buffer[T]) decodeFailure(lsn uint64, payload []byte, err error) (DecodeAction, error) {
	f := b.cfg.onDecodeFailure
	if f == nil {
		return DropRecord, nil
	}
	var action DecodeAction
	if perr := protect(func() { action = f(DecodeFailure{LSN: lsn, Payload: payload, Err: err}) }); perr != nil {
		return StopBuffer, fmt.Errorf("WithOnDecodeFailure handler: %w", perr)
	}
	return action, nil
}

// completeRange acknowledges everything the batch's range covers: its own
// records and the skipped ones inside it, which sit in the log holding capacity
// until the range is done with.
func (b *Buffer[T]) completeRange(p pending[T]) {
	b.complete(p.rangeFrom, p.rangeTo, p.count+p.skipCount, p.bytes+p.skipBytes)
}

// aborting reports whether Close or a fatal failure has stopped delivery.
func (b *Buffer[T]) aborting() bool {
	select {
	case <-b.abort:
		return true
	default:
		return b.err() != nil
	}
}

// complete marks an LSN range as handled and gives back the capacity the
// low-water mark has moved past.
//
// A range acknowledged ahead of the mark keeps holding its capacity: the log
// cannot be truncated below the mark, so those records are still on disk, and
// releasing them would let the configured capacity admit writes without bound
// while one stuck batch pins the mark in place.
func (b *Buffer[T]) complete(from, to uint64, count, bytes int64) {
	mark, freedCount, freedBytes := b.acks.ack(from, to, count, bytes)
	b.ages.trim(mark)
	b.release(freedCount, freedBytes)
	b.progress.signal()
}

func (b *Buffer[T]) checkpointer() {
	defer close(b.cpDone)
	ticker := time.NewTicker(b.cfg.checkpointInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			b.persist()
		case <-b.cpStop:
			return
		}
	}
}

// persist writes the low-water mark and drops the log segments below it.
//
// Rotation can make the old active segment eligible for removal even when
// the first write to its successor failed. Always try to reclaim space up to
// the durable checkpoint, even if the mark hasn't moved or writing it failed.
//
// The durable checkpoint is tracked apart from lastCP: when a write succeeds
// but the truncation after it fails, a retry whose write then fails (a full
// disk) must still truncate up to the mark already on disk, not the older one
// last reported.
func (b *Buffer[T]) persist() {
	last, target := b.lastCP.Load(), b.acks.mark()
	if target > b.durableCP {
		if err := wal.WriteCheckpoint(b.dir, target); err != nil {
			b.noteRetryable(fmt.Errorf("batch: write checkpoint: %w", err))
		} else {
			b.durableCP = target
		}
	}
	durable := b.durableCP
	first := b.log.FirstLSN()
	err := b.log.Truncate(durable + 1)
	if first != b.log.FirstLSN() {
		b.nudge() // release a reader still holding the old segment open
		b.space.signal()
	}
	if err != nil {
		b.noteRetryable(fmt.Errorf("batch: truncate log: %w", err))
		return
	}
	if durable == target {
		b.clearRetryable()
	}
	if durable > last {
		// Publish only after both steps succeed. A failed truncation must
		// still produce one checkpoint notification when the retry succeeds.
		b.lastCP.Store(durable)
		b.checkpointed(durable)
	}
}

// Flush waits until every record written before the call has been resolved:
// accepted by the sink, handed to the dead-letter sink, or dropped — by the
// backpressure policy, by a decode failure, or by running out of retries.
//
// It means "nothing written before this call is still pending", not "everything
// written before this call reached the sink". The low-water mark it waits on
// advances past records that were disposed of just as it does past delivered
// ones, because both are equally done with the log. Compare Stats().Flushed,
// Dropped and DeadLettered across the call to tell the outcomes apart.
//
// A partial batch is dispatched immediately rather than waiting out the flush
// interval. Flush returns the buffer's fatal error if it has one, or ctx's
// error if ctx expires first.
func (b *Buffer[T]) Flush(ctx context.Context) error {
	target := b.log.DurableLSN()
	for {
		waiting := b.progress.wait()
		if b.acks.mark() >= target {
			return b.err()
		}
		if err := b.err(); err != nil {
			return err
		}
		if b.aborting() {
			return cmp.Or(b.err(), ErrClosed)
		}
		b.forceFlush.Store(true)
		b.nudge()
		select {
		case <-waiting:
		case <-b.failed:
			return b.err()
		case <-b.abort:
			return cmp.Or(b.err(), ErrClosed)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Close stops accepting writes, drains what is buffered to the sink, records the
// checkpoint, and releases the directory.
//
// If ctx expires first, Close stops waiting and returns its error. Nothing is
// lost: unacknowledged records stay in the log and are replayed on the next
// Open. A sink that ignores its context can still stall shutdown.
//
// Called from a WithAsyncObserver hook, Close does not wait for the hooks queued
// behind that one: they run on the goroutine making the call, after it returns.
func (b *Buffer[T]) Close(ctx context.Context) error {
	var obsSeq uint64
	if b.obs != nil {
		obsSeq = b.obs.seq.Load()
	}
	closer := false
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.sealed = true
		b.mu.Unlock()

		close(b.closing)  // release writers parked on the capacity gate
		b.closingCancel() // and any parked inside a Policy
		b.writers.Wait()  // let already-accepted writes finish appending
		close(b.drainNow)

		timedOut := false
		select {
		case <-b.drained:
		case <-ctx.Done():
			timedOut = true
		}
		if !timedOut {
			done := make(chan struct{})
			go func() { b.deliveries.Wait(); close(done) }()
			select {
			case <-done:
			case <-ctx.Done():
				timedOut = true
			}
		}

		// Abort unblocks the flusher and any delivery sitting in backoff. The
		// log must not be closed until the flusher has actually stopped
		// reading from it, so wait for it unconditionally.
		close(b.abort)
		b.deliverCancel()
		<-b.drained
		b.deliveries.Wait()

		close(b.cpStop)
		<-b.cpDone
		b.persist()

		// No event can be raised past this point, so the dispatcher is told to
		// finish what it has queued; it outlives the final persist, so that last
		// checkpoint is still reported.
		if b.obs != nil {
			b.obs.stop()
		}

		err := b.log.Close()
		if err == nil && timedOut {
			err = ctx.Err()
		}
		if ferr := b.err(); err == nil && ferr != nil {
			err = ferr
		}
		b.closeErr = err
		closer = true
	})

	// The dispatcher is waited for outside closeOnce, and only by the call that
	// did the shutdown. An asynchronous hook may call Close, and if it does while
	// another goroutine is shutting down, it blocks in closeOnce.Do: waiting for
	// the dispatcher inside Do would be waiting on a hook that is waiting on us.
	// When the hook is the one shutting down, the dispatcher it would wait for is
	// its own goroutine, so it does not wait at all; the queue drains once it
	// returns.
	//
	// This wait is bounded by ctx where the ones above it are not, and the
	// asymmetry is the point: abandoning a dispatcher goroutine costs a leaked
	// goroutine and some metrics, while closing the log out from under the
	// flusher would cost records. A hook wedged here does not fail the Close
	// either — everything is already durable by now.
	if closer && b.obs != nil && !b.obs.onGoroutine(obsSeq) {
		select {
		case <-b.obs.done:
		case <-ctx.Done():
		}
	}
	// closeOnce.Do happens-before every later Do return, so closeErr is safe to
	// read here and repeated calls report the first outcome instead of nil.
	return b.closeErr
}

// Stats is a point-in-time view of the buffer, suitable for exporting as
// metrics. The counters are cumulative since Open.
type Stats struct {
	Written      uint64 // records accepted by Write
	Flushed      uint64 // records the sink accepted
	Dropped      uint64 // records discarded by policy, decode failure, or exhausted retries
	DeadLettered uint64 // records handed to the dead-letter sink
	Retries      uint64 // failed flush attempts

	PendingRecords int64 // unflushed backlog
	PendingBytes   int64
	OldestAge      time.Duration

	DiskFullEvents uint64 // writes that found the log unable to grow

	// ObserverDropped counts events the asynchronous observer's queue could not
	// accept, plus any callback that panicked, synchronous or not. Anything
	// above zero means the metrics are incomplete, not that records were lost.
	ObserverDropped uint64

	Checkpoint   uint64 // last persisted low-water mark
	DurableLSN   uint64 // highest LSN in the log
	SinkFailures int64  // consecutive failed flushes

	// Err is set once the buffer has hit an unrecoverable error. Records
	// already written stay durable and replay on the next Open.
	Err error

	// CheckpointErr is set while checkpointing or truncation keeps failing,
	// typically because the disk is full. It clears itself once a checkpoint
	// succeeds; the buffer keeps accepting and delivering records meanwhile.
	CheckpointErr error
}

// Stats returns a snapshot of the buffer's counters.
func (b *Buffer[T]) Stats() Stats {
	age := b.ages.oldest(b.now())
	return Stats{
		Written:         b.counters.written.Load(),
		Flushed:         b.counters.flushed.Load(),
		Dropped:         b.counters.dropped.Load(),
		DeadLettered:    b.counters.deadLettered.Load(),
		Retries:         b.counters.retries.Load(),
		DiskFullEvents:  b.counters.diskFull.Load(),
		ObserverDropped: b.observerDropped(),
		PendingRecords:  b.pendingRecords.Load(),
		PendingBytes:    b.pendingBytes.Load(),
		OldestAge:       age,
		Checkpoint:      b.lastCP.Load(),
		DurableLSN:      b.log.DurableLSN(),
		SinkFailures:    b.sinkFailures.Load(),
		Err:             b.err(),
		CheckpointErr:   b.retryableErr(),
	}
}

// observerDropped reports the hooks that panicked and, with WithAsyncObserver,
// the events its queue could not take.
func (b *Buffer[T]) observerDropped() uint64 {
	n := b.observerPanics.Load()
	if b.obs != nil {
		n += b.obs.dropped.Load()
	}
	return n
}

// noteRetryable records a failure that the next checkpoint tick will retry.
func (b *Buffer[T]) noteRetryable(err error) { b.cpErr.Store(&err) }

func (b *Buffer[T]) clearRetryable() { b.cpErr.Store(nil) }

func (b *Buffer[T]) retryableErr() error {
	if p := b.cpErr.Load(); p != nil {
		return *p
	}
	return nil
}

// fail records an unrecoverable error and wakes every waiter: writers parked on
// the capacity or disk-full gates, callers parked in Flush, the flusher, and
// deliveries waiting in retry backoff.
func (b *Buffer[T]) fail(err error) {
	if b.fatalErr.CompareAndSwap(nil, &err) {
		close(b.failed)
		b.deliverCancel()
		b.closingCancel()
	}
	b.space.signal()
	b.progress.signal()
	b.nudge()
}

func (b *Buffer[T]) err() error {
	if p := b.fatalErr.Load(); p != nil {
		return *p
	}
	return nil
}
