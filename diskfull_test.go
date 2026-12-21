package batch

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/elqsar/better-batch/internal/wal"
)

// withWriteFault swaps the log's segment write so a test can simulate a full
// disk. It lives in a test file so it stays out of the library.
func withWriteFault(fn func(*os.File, []byte) (int, error)) Option {
	return func(c *config) { c.wal.WriteFunc = fn }
}

// isSegment tells the log's two kinds of write apart: the hook covers both
// segment appends and the LSN reservation, and a test usually wants one of them.
func isSegment(f *os.File) bool { return strings.HasSuffix(f.Name(), ".log") }

// noRoom is what a filesystem out of room looks like coming back from a write.
// Production never returns a bare errno: os.File.Write wraps it in a PathError,
// and the classifier has to see through that, so the fault injectors reproduce
// the real shape rather than the convenient one.
func noRoom(f *os.File, errno syscall.Errno) error {
	return &fs.PathError{Op: "write", Path: f.Name(), Err: errno}
}

// outOfRoom is the pair of errnos that mean the log cannot grow: the device is
// full, or a quota says it is. A network filesystem usually reports the second.
// Both have to reach the backpressure policy, so the tests run over both.
var outOfRoom = map[string]syscall.Errno{
	"ENOSPC": syscall.ENOSPC,
	"EDQUOT": syscall.EDQUOT,
}

// enospcAfter returns a write function whose segment writes start failing once
// the flag is set, leaving the reservation alone.
func enospcAfter(failing *atomic.Bool) func(*os.File, []byte) (int, error) {
	return writeFailsAfter(failing, syscall.ENOSPC)
}

func writeFailsAfter(failing *atomic.Bool, errno syscall.Errno) func(*os.File, []byte) (int, error) {
	return func(f *os.File, b []byte) (int, error) {
		if failing.Load() && isSegment(f) {
			return 0, noRoom(f, errno)
		}
		return f.Write(b)
	}
}

// writeFailsReserving is the mirror image: only the reservation write fails.
// That is the other write on the accept path, and the one a full disk hits
// first, because a fresh directory claims its first block of LSNs before it can
// stage anything.
func writeFailsReserving(failing *atomic.Bool, errno syscall.Errno) func(*os.File, []byte) (int, error) {
	return func(f *os.File, b []byte) (int, error) {
		if failing.Load() && !isSegment(f) {
			return 0, noRoom(f, errno)
		}
		return f.Write(b)
	}
}

func TestDiskFullRejectSurfacesErrDiskFull(t *testing.T) {
	for name, errno := range outOfRoom {
		t.Run(name, func(t *testing.T) {
			var failing atomic.Bool
			failing.Store(true)

			b := openBuf(t, t.TempDir(), &recorder{}, fast(
				WithOnFull(Reject()),
				withWriteFault(writeFailsAfter(&failing, errno)),
			)...)
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_ = b.Close(ctx)
			}()

			err := b.Write(context.Background(), "no room")
			if !errors.Is(err, ErrDiskFull) {
				t.Fatalf("Write with %s = %v, want ErrDiskFull", name, err)
			}
			if s := b.Stats(); s.DiskFullEvents == 0 {
				t.Fatalf("Stats.DiskFullEvents is 0 for %s; a log that cannot grow must be visible in metrics", name)
			}
		})
	}
}

func TestDiskFullDropNewestKeepsWritesSucceeding(t *testing.T) {
	var failing atomic.Bool
	failing.Store(true)

	b := openBuf(t, t.TempDir(), &recorder{}, fast(
		WithOnFull(DropNewest()),
		withWriteFault(enospcAfter(&failing)),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx := context.Background()
	for i := range 20 {
		if err := b.Write(ctx, fmt.Sprintf("e%d", i)); err != nil {
			t.Fatalf("DropNewest must never fail a write, got %v on record %d", err, i)
		}
	}
	if s := b.Stats(); s.Dropped != 20 {
		t.Fatalf("Stats.Dropped = %d, want 20", s.Dropped)
	}
}

// TestDiskFullBlocksThenRecovers is the case the buffer previously could not
// survive at all: a failed commit used to poison the log for good.
func TestDiskFullBlocksThenRecovers(t *testing.T) {
	var failing atomic.Bool
	sink := &recorder{}

	b := openBuf(t, t.TempDir(), sink, fast(
		WithOnFull(Block()),
		withWriteFault(enospcAfter(&failing)),
	)...)
	ctx := context.Background()

	for i := range 10 {
		if err := b.Write(ctx, fmt.Sprintf("before-%d", i)); err != nil {
			t.Fatal(err)
		}
	}

	failing.Store(true)
	// Free the "disk" shortly after the writer has parked on it.
	go func() {
		time.Sleep(150 * time.Millisecond)
		failing.Store(false)
	}()

	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := b.Write(wctx, "after-recovery"); err != nil {
		t.Fatalf("Write did not recover once space came back: %v", err)
	}

	fctx, fcancel := context.WithTimeout(ctx, 10*time.Second)
	defer fcancel()
	if err := b.Flush(fctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	closeBuf(t, b)

	seen := sink.seen()
	if len(seen) != 11 {
		t.Fatalf("sink got %d records, want 11 (10 before the disk filled plus the one after)", len(seen))
	}
	if seen[len(seen)-1] != "after-recovery" {
		t.Fatalf("last record delivered was %q, want after-recovery", seen[len(seen)-1])
	}
}

// TestDiskFullDoesNotCorruptTheLog checks that records the log rejected leave no
// trace: the surviving records must stay contiguous and replay cleanly.
func TestDiskFullDoesNotCorruptTheLog(t *testing.T) {
	dir := t.TempDir()
	var failing atomic.Bool
	sink := &recorder{}
	sink.failAll.Store(true) // nothing gets acknowledged, so everything replays

	b := openBuf(t, dir, sink, fast(
		WithSync(SyncAlways, 0),
		WithOnFull(Reject()),
		WithRetry(Backoff{Initial: time.Second, Jitter: 0}, 0),
		withWriteFault(enospcAfter(&failing)),
	)...)

	ctx := context.Background()
	var accepted []string
	for i := range 40 {
		failing.Store(i%3 == 1) // the disk comes and goes
		rec := fmt.Sprintf("e%02d", i)
		err := b.Write(ctx, rec)
		switch {
		case err == nil:
			accepted = append(accepted, rec)
		case errors.Is(err, ErrDiskFull):
		default:
			t.Fatalf("record %d: %v", i, err)
		}
	}
	failing.Store(false)
	cctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	_ = b.Close(cctx)

	if len(accepted) == 0 {
		t.Fatal("no write was accepted; the fault injector never let anything through")
	}

	// Reopen with a working sink: every accepted record must still be there.
	up := &recorder{}
	b2 := openBuf(t, dir, up, fast()...)
	fctx, fcancel := context.WithTimeout(ctx, 10*time.Second)
	defer fcancel()
	if err := b2.Flush(fctx); err != nil {
		t.Fatalf("Flush after reopen: %v", err)
	}
	closeBuf(t, b2)

	got := up.seen()
	if len(got) != len(accepted) {
		t.Fatalf("replayed %d records, want the %d that Write accepted", len(got), len(accepted))
	}
	for i := range got {
		if got[i] != accepted[i] {
			t.Fatalf("record %d replayed as %q, want %q; the log lost or reordered records around the failures",
				i, got[i], accepted[i])
		}
	}
}

// A full disk stops the log claiming sequence numbers, which happens before a
// record is staged rather than during the commit. That failure has to reach the
// backpressure policy like any other: returning it raw would skip Reject,
// DropOldest, Block, the disk-full metric, and the retry once space comes back.
func TestDiskFullWhileReservingRunsThePolicy(t *testing.T) {
	for name, errno := range outOfRoom {
		t.Run(name, func(t *testing.T) {
			var failing atomic.Bool
			failing.Store(true) // fails the first reservation, on the first write

			b := openBuf(t, t.TempDir(), &recorder{}, fast(
				WithOnFull(Reject()),
				withWriteFault(writeFailsReserving(&failing, errno)),
			)...)
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_ = b.Close(ctx)
			}()

			err := b.Write(context.Background(), "no room to number this")
			if !errors.Is(err, ErrDiskFull) {
				t.Fatalf("Write that could not reserve an LSN with %s = %v, want ErrDiskFull", name, err)
			}
			if s := b.Stats(); s.DiskFullEvents == 0 {
				t.Fatalf("Stats.DiskFullEvents is 0 for %s; a reservation that found no room must be visible in metrics", name)
			}

			// And it is transient: once there is room, the same buffer works.
			failing.Store(false)
			if err := b.Write(context.Background(), "room now"); err != nil {
				t.Fatalf("Write after space came back: %v", err)
			}
			fctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := b.Flush(fctx); err != nil {
				t.Fatalf("Flush: %v", err)
			}
		})
	}
}

// withRollbackSyncFault fails the fsync a rollback makes after cutting a failed
// commit back out of the segment. That is the one failure that breaks the log
// for good, so it has its own hook.
func withRollbackSyncFault(fn func(*os.File) error) Option {
	return func(c *config) { c.wal.RollbackSyncFunc = fn }
}

// TestBrokenLogFailsInsteadOfRetryingForever covers the case where a failed
// commit could not be rolled back. The log is terminally broken then, but the
// error it keeps handing out still carries the ENOSPC that broke it — so
// classifying it as disk-full parks the writer on space that is never coming
// back. Under Block that is a livelock with nothing to see from the outside.
func TestBrokenLogFailsInsteadOfRetryingForever(t *testing.T) {
	var failing atomic.Bool
	failing.Store(true)

	b := openBuf(t, t.TempDir(), &recorder{}, fast(
		WithOnFull(Block()),
		withWriteFault(enospcAfter(&failing)),
		// The rollback's fsync fails too, which is what makes the log broken
		// rather than merely full.
		withRollbackSyncFault(func(*os.File) error { return syscall.ENOSPC }),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := b.Write(ctx, "the log cannot take this")
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("Write spun until its deadline; a broken log must fail the buffer, not look like transient disk pressure")
	}
	if !errors.Is(err, ErrFailed) {
		t.Fatalf("Write on a broken log = %v, want ErrFailed", err)
	}
	if s := b.Stats(); s.Err == nil {
		t.Fatal("Stats.Err is nil; a broken log has to be visible to a caller polling stats")
	}
}

// A writer parked on a full disk while capacity is still open must wake and
// fail with ErrFailed once the buffer itself fails, rather than spinning in
// onDiskFull forever behind a stopped flusher.
func TestDiskFullExitsWhenBufferFails(t *testing.T) {
	var failing atomic.Bool
	releaseSink := make(chan struct{})
	sink := SinkFunc[string](func(context.Context, Batch[string]) error {
		<-releaseSink
		return errSink
	})
	b := openBuf(t, t.TempDir(), sink, fast(
		WithOnFull(Block()),
		WithOnSinkError(func(SinkFailure) RetryDecision { return RetryDecision{Action: FailBuffer} }),
		withWriteFault(enospcAfter(&failing)),
	)...)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = b.Close(ctx)
	}()

	if err := b.Write(context.Background(), "first"); err != nil {
		t.Fatal(err)
	}
	failing.Store(true)

	writeErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		writeErr <- b.Write(ctx, "second")
	}()
	waitFor(t, 2*time.Second, func() bool { return b.Stats().DiskFullEvents > 0 })
	close(releaseSink)

	select {
	case err := <-writeErr:
		if !errors.Is(err, ErrFailed) {
			t.Fatalf("Write parked on full disk = %v, want ErrFailed once buffer failed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Write stayed stuck in onDiskFull after the buffer failed")
	}
}

func TestDiskFullAfterRotationReclaimsCheckpointedSegment(t *testing.T) {
	var full atomic.Bool
	var checkpoints atomic.Int32
	// Drive the checkpoint ticks by hand so the rotation falls between them.
	b := openBuf(t, t.TempDir(), &recorder{}, fast(
		WithFlush(1, 0, time.Hour),
		WithSegmentBytes(10),
		WithCheckpointInterval(time.Hour),
		WithObserver(Observer{OnCheckpoint: func(uint64) { checkpoints.Add(1) }}),
		WithOnFull(Reject()),
		withWriteFault(enospcAfter(&full)),
	)...)
	defer closeBuf(t, b)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Write(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	b.persist()
	if b.Stats().Checkpoint != 1 || b.log.FirstLSN() != 1 {
		t.Fatal("expected a checkpointed record in the active segment")
	}
	full.Store(true)
	if err := b.Write(ctx, "b"); !errors.Is(err, ErrDiskFull) {
		t.Fatalf("write after rotation = %v, want ErrDiskFull", err)
	}
	b.persist()
	if b.log.FirstLSN() != 2 || checkpoints.Load() != 1 {
		t.Fatalf("first LSN = %d, checkpoints = %d, want 2 and 1", b.log.FirstLSN(), checkpoints.Load())
	}
	full.Store(false)
	if err := b.Write(ctx, "b"); err != nil {
		t.Fatal(err)
	}
}

func TestFailedCheckpointOnlyReclaimsPreviouslyCoveredSegments(t *testing.T) {
	dir := t.TempDir()
	b := openBuf(t, dir, &recorder{}, fast(
		WithSegmentBytes(1), WithCheckpointInterval(time.Hour),
	)...)
	defer closeBuf(t, b)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, v := range []string{"a", "b", "c"} {
		if err := b.Write(ctx, v); err != nil {
			t.Fatal(err)
		}
		if err := b.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		if v == "a" {
			b.persist()
		}
	}
	// All three are acknowledged, but only the first has a durable checkpoint.
	tmp := filepath.Join(dir, "CHECKPOINT.tmp")
	if err := os.Mkdir(tmp, 0o700); err != nil {
		t.Fatal(err)
	}
	b.persist()
	if s := b.Stats(); s.CheckpointErr == nil || s.Checkpoint != 1 || b.log.FirstLSN() != 2 {
		t.Fatalf("failed checkpoint: first LSN = %d, stats = %+v", b.log.FirstLSN(), s)
	}
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	b.persist()
	if s := b.Stats(); s.CheckpointErr != nil || s.Checkpoint != 3 || b.log.FirstLSN() != 3 {
		t.Fatalf("checkpoint retry: first LSN = %d, stats = %+v", b.log.FirstLSN(), s)
	}
}

func TestDropOldestSparesReplacementAfterRollback(t *testing.T) {
	// The first writer has reserved all capacity. Keep its commit in flight
	// until the next writer has tried to evict it at least once.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started, rollback := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	fault := withWriteFault(func(f *os.File, p []byte) (int, error) {
		if isSegment(f) && first.CompareAndSwap(false, true) {
			close(started)
			select {
			case <-rollback:
				return 0, syscall.EIO
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return f.Write(p)
	})
	sink := &recorder{}
	b := openBuf(t, t.TempDir(), sink, WithSync(SyncAlways, 0), WithCapacity(1, 0), fault,
		WithOnFull(PolicyFunc(func(_ context.Context, s State) Decision {
			if s.Attempt == 2 {
				close(rollback)
			}
			return DecisionDropOldest
		})))
	firstErr := make(chan error, 1)
	go func() { firstErr <- b.Write(ctx, "rolled back") }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	replacementErr := b.Write(ctx, "replacement")
	closeBuf(t, b)
	if err := <-firstErr; !errors.Is(err, syscall.EIO) || replacementErr != nil {
		t.Fatalf("first write = %v, replacement = %v", err, replacementErr)
	}
	if got := sink.seen(); len(got) != 1 || got[0] != "replacement" || b.Stats().Dropped != 0 {
		t.Fatalf("delivered %v, dropped %d, want only the replacement delivered", got, b.Stats().Dropped)
	}
}

// withRemoveFault swaps how Truncate deletes segment files.
func withRemoveFault(fn func(string) error) Option {
	return func(c *config) { c.wal.RemoveFunc = fn }
}

func TestOpenLoweringCheckpointReclaimsBeforeWritingIt(t *testing.T) {
	dir := t.TempDir()
	stuck := &recorder{}
	stuck.failAll.Store(true)
	b := openBuf(t, dir, stuck, fast(WithSegmentBytes(1))...)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, v := range []string{"a", "b", "c"} {
		if err := b.Write(ctx, v); err != nil {
			t.Fatal(err)
		}
	}
	short, cancelShort := context.WithTimeout(ctx, 50*time.Millisecond)
	_ = b.Close(short)
	cancelShort()

	// A checkpoint past everything that survived, as a crash under SyncNever
	// leaves it. Open lowers it to the log's tail; records 1-3 sit in segments
	// at or below both marks.
	if err := wal.WriteCheckpoint(dir, 100); err != nil {
		t.Fatal(err)
	}
	if segs, _ := filepath.Glob(filepath.Join(dir, "*.log")); len(segs) < 3 {
		t.Fatalf("setup left %d segments, want one per record", len(segs))
	}
	tmp := filepath.Join(dir, "CHECKPOINT.tmp")
	if err := os.Mkdir(tmp, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := Open[string](dir, &recorder{}, stringCodec{}, fast(WithSegmentBytes(1))...); err == nil {
		t.Fatal("Open succeeded without persisting the lowered checkpoint")
	}
	// The failed write must not have kept the covered segments on disk: on a
	// full disk they are the room the write needs.
	if segs, _ := filepath.Glob(filepath.Join(dir, "*.log")); len(segs) != 1 {
		t.Fatalf("%d segments left after a failed Open, want only the tail", len(segs))
	}

	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	b2 := openBuf(t, dir, &recorder{}, fast(WithSegmentBytes(1))...)
	defer closeBuf(t, b2)
	if cp, err := wal.ReadCheckpoint(dir); err != nil || cp != 3 {
		t.Fatalf("checkpoint after recovery = %d, %v; want 3", cp, err)
	}
}

func TestFailedTruncateStillReclaimsUpToDurableCheckpoint(t *testing.T) {
	dir := t.TempDir()
	var removeFails atomic.Bool
	var checkpoints atomic.Int32
	b := openBuf(t, dir, &recorder{}, fast(
		WithSegmentBytes(1),
		WithCheckpointInterval(time.Hour),
		WithObserver(Observer{OnCheckpoint: func(uint64) { checkpoints.Add(1) }}),
		withRemoveFault(func(path string) error {
			if removeFails.Load() {
				return &fs.PathError{Op: "remove", Path: path, Err: syscall.EIO}
			}
			return os.Remove(path)
		}),
	)...)
	defer closeBuf(t, b)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	write := func(vs ...string) {
		t.Helper()
		for _, v := range vs {
			if err := b.Write(ctx, v); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Flush(ctx); err != nil {
			t.Fatal(err)
		}
	}

	write("a", "b")
	removeFails.Store(true)
	b.persist() // checkpoint 2 reaches disk, truncation fails
	if cp, _ := wal.ReadCheckpoint(dir); cp != 2 || b.log.FirstLSN() != 1 {
		t.Fatalf("checkpoint %d, first LSN %d; want 2 written and nothing truncated", cp, b.log.FirstLSN())
	}

	// The disk fills: later checkpoint writes fail, removals work again.
	removeFails.Store(false)
	if err := os.Mkdir(filepath.Join(dir, "CHECKPOINT.tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	write("c", "d")
	for range 3 {
		b.persist()
	}
	if first := b.log.FirstLSN(); first != 3 {
		t.Fatalf("first LSN = %d, want 3: segments covered by the checkpoint on disk must be reclaimed", first)
	}
	if checkpoints.Load() != 1 || b.Stats().Checkpoint != 2 {
		t.Fatalf("checkpoints = %d, Stats.Checkpoint = %d; want one notification for 2", checkpoints.Load(), b.Stats().Checkpoint)
	}

	if err := os.Remove(filepath.Join(dir, "CHECKPOINT.tmp")); err != nil {
		t.Fatal(err)
	}
	b.persist()
	if first := b.log.FirstLSN(); first != 4 || b.Stats().Checkpoint != 4 || checkpoints.Load() != 2 {
		t.Fatalf("after recovery: first LSN %d, checkpoint %d, notifications %d; want 4 (the active segment), 4, 2",
			first, b.Stats().Checkpoint, checkpoints.Load())
	}
}
