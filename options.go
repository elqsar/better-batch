package batch

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/elqsar/better-batch/internal/wal"
)

// SyncMode controls when accepted records are forced to stable storage.
type SyncMode int

const (
	// SyncPeriodic fsyncs on a timer or once enough bytes have accumulated, and
	// Write returns once that fsync is done. The interval is therefore latency a
	// write may wait, not data it may lose: it is how long the buffer holds out
	// for company, so that concurrent writes share one fsync. The default.
	SyncPeriodic SyncMode = iota

	// SyncAlways commits as soon as there is something to commit, trading
	// throughput for latency. Concurrent writers still share one fsync, so
	// throughput comes from concurrency and WriteBatch.
	SyncAlways

	// SyncNever hands records to the operating system but never fsyncs. A
	// process crash loses nothing; a machine crash may lose recent writes.
	SyncNever
)

type config struct {
	wal      wal.Options
	syncMode SyncMode // mapped into wal.SyncMode once validated

	maxRecords int64
	maxBytes   int64

	flushRecords  int
	flushBytes    int
	flushInterval time.Duration

	maxInFlight int
	policy      Policy

	backoff     Backoff
	maxAttempts int
	deadLetter  any

	// A nil dlqBackoff inherits backoff, so a caller who tuned WithRetry and
	// never thought about the dead-letter sink gets their own ladder rather
	// than the stock one.
	dlqBackoff  *Backoff
	dlqAttempts int

	onDecodeFailure func(DecodeFailure) DecodeAction
	onSinkError     func(SinkFailure) RetryDecision

	checkpointInterval time.Duration
	observer           Observer

	// observerQueue is the depth of the asynchronous observer's queue. Zero
	// means the callbacks run inline on whichever goroutine reached the event,
	// which is the default and costs exactly what a direct call costs.
	observerQueue int
}

// deadLetterBackoff resolves the ladder the dead-letter sink retries on.
func (c config) deadLetterBackoff() Backoff {
	if c.dlqBackoff != nil {
		return *c.dlqBackoff
	}
	return c.backoff
}

func defaults() config {
	return config{
		maxRecords:         1_000_000,
		maxBytes:           1 << 30,
		flushRecords:       1000,
		flushBytes:         4 << 20,
		flushInterval:      time.Second,
		maxInFlight:        1,
		policy:             Block(),
		backoff:            Backoff{Jitter: 0.2},
		maxAttempts:        0, // retry forever; a durable buffer should not drop by default
		dlqAttempts:        3,
		checkpointInterval: 200 * time.Millisecond,
	}
}

// Option configures a Buffer.
type Option func(*config)

// WithSync selects the durability policy. interval applies to SyncPeriodic and
// bounds how long a write waits to be committed with others; it defaults to 5ms.
func WithSync(mode SyncMode, interval time.Duration) Option {
	return func(c *config) {
		c.syncMode = mode
		c.wal.SyncInterval = interval
	}
}

// walSyncMode maps the public mode explicitly rather than converting the
// integer, so reordering either set of constants cannot silently change what a
// caller asked for. A mode it does not know is reported rather than read as the
// default: a caller who asked for something else would get weaker durability
// than they believe they have, or slower writes, and no sign of either.
func walSyncMode(m SyncMode) (wal.SyncMode, bool) {
	switch m {
	case SyncPeriodic:
		return wal.SyncPeriodic, true
	case SyncAlways:
		return wal.SyncAlways, true
	case SyncNever:
		return wal.SyncNever, true
	default:
		return 0, false
	}
}

// validate reports every option that cannot mean what the caller asked for. An
// option that quietly fell back to its default instead would hide a typo or a
// sign error until the buffer behaved differently under load, which is the
// worst time to find out. Zero keeps its documented meaning — the default, or
// unlimited — so only values no reading can make sense of are refused.
func (c *config) validate() error {
	var errs []error
	bad := func(option, format string, args ...any) {
		errs = append(errs, fmt.Errorf("%w: %s: %s", ErrInvalidOption, option, fmt.Sprintf(format, args...)))
	}
	if _, ok := walSyncMode(c.syncMode); !ok {
		bad("WithSync", "unknown SyncMode %d", c.syncMode)
	}
	if c.wal.SyncInterval < 0 {
		bad("WithSync", "negative interval %v", c.wal.SyncInterval)
	}
	if c.wal.MaxSegmentBytes < 0 {
		bad("WithSegmentBytes", "negative size %d", c.wal.MaxSegmentBytes)
	}
	if n := c.wal.MaxRecordBytes; n < 0 || int64(n) > wal.MaxRecordLimit {
		bad("WithMaxRecordBytes", "%d is outside 0..%d, the most a record header can describe", n, int64(wal.MaxRecordLimit))
	}
	if c.maxRecords < 0 || c.maxBytes < 0 {
		bad("WithCapacity", "negative limit (%d records, %d bytes)", c.maxRecords, c.maxBytes)
	}
	if c.flushRecords < 0 || c.flushBytes < 0 || c.flushInterval < 0 {
		bad("WithFlush", "negative trigger (%d records, %d bytes, %v)", c.flushRecords, c.flushBytes, c.flushInterval)
	}
	if c.maxInFlight < 0 {
		bad("WithMaxInFlight", "negative count %d", c.maxInFlight)
	}
	if c.maxAttempts < 0 {
		bad("WithRetry", "negative maxAttempts %d", c.maxAttempts)
	}
	if c.dlqAttempts < 0 {
		bad("WithDeadLetterRetry", "negative maxAttempts %d", c.dlqAttempts)
	}
	checkBackoff := func(option string, b Backoff) {
		if b.Initial < 0 || b.Max < 0 {
			bad(option, "negative backoff duration (Initial=%v, Max=%v)", b.Initial, b.Max)
		}
		if b.Factor < 0 || math.IsNaN(b.Factor) || math.IsInf(b.Factor, 0) {
			bad(option, "invalid backoff factor %v", b.Factor)
		}
		if b.Jitter < 0 || b.Jitter > 1 || math.IsNaN(b.Jitter) {
			bad(option, "jitter %v outside 0..1", b.Jitter)
		}
	}
	checkBackoff("WithRetry", c.backoff)
	if c.dlqBackoff != nil {
		checkBackoff("WithDeadLetterRetry", *c.dlqBackoff)
	}
	if c.checkpointInterval < 0 {
		bad("WithCheckpointInterval", "negative interval %v", c.checkpointInterval)
	}
	return errors.Join(errs...)
}

// WithSegmentBytes sets the soft cap on log segment size. Rotation happens
// between commit rounds, so a segment may overshoot by up to one commit batch.
func WithSegmentBytes(n int64) Option {
	return func(c *config) { c.wal.MaxSegmentBytes = n }
}

// WithMaxRecordBytes caps the encoded size of a single record. An oversized
// record fails the entire write with ErrTooLarge before the policy runs.
func WithMaxRecordBytes(n int) Option {
	return func(c *config) { c.wal.MaxRecordBytes = n }
}

// WithCapacity bounds the backlog the log still holds. Exceeding either limit
// hands the write to the configured Policy. Zero means unlimited, which makes
// the sink the only thing standing between a burst and a full disk.
//
// A single write above either limit is a different matter: it could not be
// admitted by an empty buffer either, so it fails with ErrTooLarge rather than
// consulting the Policy about space that can never exist.
//
// The backlog is measured against the low-water mark rather than against what
// the sink has taken, because that is what the disk holds: records behind a
// batch that has not finished keep their capacity until it lands and the log
// can be truncated past them. That includes records nobody will deliver — ones
// a policy dropped, or ones that would not decode — since those sit in the log
// like any other until the mark passes them.
func WithCapacity(maxRecords int64, maxBytes int64) Option {
	return func(c *config) {
		c.maxRecords = maxRecords
		c.maxBytes = maxBytes
	}
}

// WithFlush sets the batch-out triggers: a batch is dispatched once it holds
// maxRecords records or maxBytes of encoded payload, or once maxInterval has
// passed with anything buffered. Zero leaves a trigger at its default.
func WithFlush(maxRecords, maxBytes int, maxInterval time.Duration) Option {
	return func(c *config) {
		if maxRecords != 0 {
			c.flushRecords = maxRecords
		}
		if maxBytes != 0 {
			c.flushBytes = maxBytes
		}
		if maxInterval != 0 {
			c.flushInterval = maxInterval
		}
	}
}

// WithMaxInFlight allows n batches to be delivered concurrently. The default of
// 1 preserves order; above that, batches can reach the sink out of order and
// the sink must be safe for concurrent use.
func WithMaxInFlight(n int) Option {
	return func(c *config) {
		if n != 0 {
			c.maxInFlight = n
		}
	}
}

// WithOnFull sets the backpressure policy. The default is Block.
func WithOnFull(p Policy) Option {
	return func(c *config) {
		if p != nil {
			c.policy = p
		}
	}
}

// WithRetry configures flush retries. maxAttempts of 0 retries forever, which
// is the default: a durable buffer that drops data on a transient outage is not
// doing its job. With a positive maxAttempts, an exhausted batch goes to the
// dead-letter sink, or is dropped and counted if there is none.
//
// A zero field in b takes its default, except Jitter, where zero means no
// randomisation. The buffer's own default is 0.2, which is what stops a fleet
// that shared an outage from retrying in lockstep.
func WithRetry(b Backoff, maxAttempts int) Option {
	return func(c *config) {
		c.backoff = b
		c.maxAttempts = maxAttempts
	}
}

// WithDeadLetter sets where batches go once they have exhausted their retries.
func WithDeadLetter[T any](s Sink[T]) Option {
	return func(c *config) { c.deadLetter = s }
}

// WithDeadLetterRetry configures retries for the dead-letter sink itself.
//
// It defaults to three attempts on the primary sink's backoff ladder. A
// dead-letter sink is where records go to survive, so one transient failure
// should not be the end of them — but a dead-letter sink that is also down must
// not wedge the pipeline behind it, so unlike WithRetry this is bounded by
// default. maxAttempts of 0 retries forever.
//
// A zero field in b takes its default, exactly as in WithRetry.
func WithDeadLetterRetry(b Backoff, maxAttempts int) Option {
	return func(c *config) {
		d := b
		c.dlqBackoff = &d
		c.dlqAttempts = maxAttempts
	}
}

// WithOnDecodeFailure decides what happens to a record the codec will not
// decode. Payloads are bytes the buffer itself wrote and every record is
// checksummed, so in practice this means the codec has changed since the record
// was written — a rollout replaying a backlog the previous build produced.
//
// The default drops the record and counts ReasonDecode, which keeps the pipeline
// moving at the cost of the record. Returning StopBuffer instead keeps the
// record: delivery halts, the buffer fails, and nothing at or after that LSN is
// acknowledged, so a restart with a codec that understands it delivers it.
// Any earlier records in the partial batch are also left for replay.
//
// The handler runs on the flusher's goroutine, so blocking in it blocks
// delivery, and calling back into the Buffer from it will deadlock.
// WithAsyncObserver does not help here: the buffer acts on what this returns,
// so it has to be answered before the flusher can carry on. Writing the
// payload somewhere is the point; anything slower is not.
func WithOnDecodeFailure(f func(DecodeFailure) DecodeAction) Option {
	return func(c *config) { c.onDecodeFailure = f }
}

// WithOnSinkError classifies the errors a sink returns, so that a destination
// having a problem and a destination giving a verdict stop sharing one retry
// ladder.
//
// They are not the same failure and one setting cannot serve both. Retrying
// forever is right for an outage and is the default for that reason; applied to
// a batch the destination will never accept, it is a stall. That batch holds
// its delivery slot, so with the default MaxInFlight of 1 nothing else is
// delivered; its records are never acknowledged, so the low-water mark cannot
// move and the capacity behind it is never released; and the writers fill the
// buffer and park. Bounding the attempts instead only moves the problem onto
// the outage, which now dead-letters records that would have succeeded.
//
// The handler returns RetryBatch to use the configured ladder, DeadLetterBatch
// to stop asking and send this batch to the dead-letter sink, or FailBuffer to
// stop the buffer with everything kept. Reach for FailBuffer when the fault is
// the destination rather than the batch — bad credentials, a misrouted
// endpoint — since dead-lettering would then empty the backlog into the
// quarantine over something a restart fixes. RetryDecision.After overrides the
// backoff for one attempt, for a destination that says when to come back.
//
// A sink written for this package can wrap ErrPermanent or RetryAfter instead
// and skip the handler entirely; the handler is what a sink returning somebody
// else's error type needs, since it can match on that type from the outside.
//
// It runs on the delivery goroutine, after the sink call it is deciding about,
// and never for an error caused by the buffer cancelling delivery during
// shutdown or after a fatal failure. Calling back into the Buffer
// from it will deadlock, and WithAsyncObserver does not help: the buffer acts
// on what this returns, so it has to be answered before the batch can move on.
func WithOnSinkError(f func(SinkFailure) RetryDecision) Option {
	return func(c *config) { c.onSinkError = f }
}

// WithObserver attaches callbacks for the events the buffer emits: writes,
// flush attempts, drops, dead letters, backpressure decisions and checkpoints.
//
// It is how metrics get out without the library depending on any particular
// metrics package. Every field of the Observer is optional. See the package
// README for worked Prometheus and OpenTelemetry wiring.
func WithObserver(o Observer) Option {
	return func(c *config) { c.observer = o; c.observerQueue = 0 }
}

// defaultObserverQueue is the queue depth WithAsyncObserver falls back to. It is
// large enough to absorb a burst of flush attempts and drops without being a
// meaningful amount of memory.
const defaultObserverQueue = 1024

// WithAsyncObserver attaches an Observer whose callbacks run on a goroutine of
// the buffer's own, rather than on whichever goroutine reached the event.
//
// It buys back the two things a synchronous Observer costs. A hook that blocks
// can no longer stall the flusher or hold one of the MaxInFlight delivery slots,
// and a hook may call back into the Buffer — Write, Flush, Close and all — with
// nothing to deadlock against, because the goroutine whose progress it would
// have been waiting on has already moved on.
//
// The price is that events are dropped rather than queued without bound when a
// hook cannot keep up. Stats().ObserverDropped counts them, alongside any hook
// that panicked, so a hook that is too slow or too fragile shows up as missing
// metrics instead of as missing throughput. A queue of zero or less gets a
// reasonable default.
//
// It does not apply to Policy.OnFull, WithOnSinkError or WithOnDecodeFailure:
// the buffer acts on what those return, so they have to stay synchronous.
func WithAsyncObserver(o Observer, queue int) Option {
	if queue <= 0 {
		queue = defaultObserverQueue
	}
	return func(c *config) { c.observer = o; c.observerQueue = queue }
}

// Salvage describes damage that WithSalvage cut out of the log while opening it.
type Salvage struct {
	// Path is the damaged segment file. It now ends at Offset.
	Path string

	// Offset is where the first bad record started. Every record before it was
	// intact and is kept.
	Offset int64

	// DiscardedBytes is how much was cut, from Offset to the end of the
	// segment. The records in it cannot be counted: the damage is what would
	// have said where each one ends.
	DiscardedBytes int64

	// Kept is the file the discarded bytes were copied to, beside the segment.
	// The buffer never reads or deletes it; it is there for forensics, or for
	// recovering records by hand.
	Kept string

	// Cause describes the damage recovery found.
	Cause error
}

// WithSalvage makes Open cut damage out of the log instead of refusing to open
// it.
//
// By default Open fails on a bad record that is not a torn tail — a checksum
// failure with intact records after it, or a segment cut short that is not the
// last one — because truncating there discards records the writer was told were
// durable, and the only way forward is an operator's decision. WithSalvage is
// that decision made in advance: the damaged segment is cut back to its last
// good record, the bytes from there on are copied to a .corrupt file beside it,
// and the sequence numbers of the records lost with them become a gap that is
// never reused. Every segment after the damage is kept and delivered.
//
// What is lost is the rest of the damaged segment, up to WithSegmentBytes of
// records, which are gone from the pipeline without being counted as dropped:
// nothing can say how many there were. f is called once per damaged segment,
// before Open returns, and may be nil. Reach for this on a buffer that must come
// back unattended, and alert on f; leave it off where a person should look first.
//
// A record above WithMaxRecordBytes whose checksum verifies is not damage — it
// was written under a larger limit — and still fails Open.
func WithSalvage(f func(Salvage)) Option {
	return func(c *config) {
		c.wal.Salvage = func(s wal.Salvage) {
			if f != nil {
				f(Salvage{Path: s.Path, Offset: s.Offset, DiscardedBytes: s.DiscardedBytes, Kept: s.Kept, Cause: s.Cause})
			}
		}
	}
}

// WithCheckpointInterval sets how often the low-water mark is persisted.
//
// The checkpoint is an optimisation, not a correctness requirement: a crash
// replays from the last one, so a longer interval trades duplicate deliveries
// after a crash for fewer fsyncs during normal running.
func WithCheckpointInterval(d time.Duration) Option {
	return func(c *config) {
		if d != 0 {
			c.checkpointInterval = d
		}
	}
}
