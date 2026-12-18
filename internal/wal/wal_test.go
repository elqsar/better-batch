package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func open(t *testing.T, dir string, opts Options) *Log {
	t.Helper()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

// readAll drains a log from fromLSN and returns the payloads it yielded.
func readAll(t *testing.T, l *Log, fromLSN uint64) (lsns []uint64, payloads [][]byte) {
	t.Helper()
	r, err := l.NewReader(fromLSN)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()
	for {
		lsn, p, err := r.Next()
		if errors.Is(err, ErrNoData) {
			return lsns, payloads
		}
		if err != nil {
			t.Fatalf("Next at LSN %d: %v", lsn, err)
		}
		lsns = append(lsns, lsn)
		payloads = append(payloads, bytes.Clone(p))
	}
}

func payload(i int) []byte { return []byte(fmt.Sprintf("record-%08d", i)) }

func TestAppendAndRead(t *testing.T) {
	l := open(t, t.TempDir(), Options{SyncMode: SyncAlways})
	ctx := context.Background()

	for i := range 100 {
		lsn, err := l.Append(ctx, payload(i))
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		if want := uint64(i + 1); lsn != want {
			t.Fatalf("LSN = %d, want %d", lsn, want)
		}
	}

	lsns, payloads := readAll(t, l, 0)
	if len(payloads) != 100 {
		t.Fatalf("read %d records, want 100", len(payloads))
	}
	for i, p := range payloads {
		if !bytes.Equal(p, payload(i)) {
			t.Fatalf("record %d = %q, want %q", i, p, payload(i))
		}
		if lsns[i] != uint64(i+1) {
			t.Fatalf("record %d has LSN %d, want %d", i, lsns[i], i+1)
		}
	}
}

func TestAppendBatch(t *testing.T) {
	l := open(t, t.TempDir(), Options{SyncMode: SyncAlways})

	batch := [][]byte{payload(0), payload(1), payload(2)}
	first, err := l.AppendBatch(context.Background(), batch)
	if err != nil {
		t.Fatalf("AppendBatch: %v", err)
	}
	if first != 1 {
		t.Fatalf("first LSN = %d, want 1", first)
	}
	if got := l.DurableLSN(); got != 3 {
		t.Fatalf("DurableLSN = %d, want 3", got)
	}
	_, payloads := readAll(t, l, 0)
	if len(payloads) != 3 {
		t.Fatalf("read %d records, want 3", len(payloads))
	}
}

func TestReopenRecovers(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	l, err := Open(dir, Options{SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 50 {
		if _, err := l.Append(ctx, payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	l2 := open(t, dir, Options{SyncMode: SyncAlways})
	_, payloads := readAll(t, l2, 0)
	if len(payloads) != 50 {
		t.Fatalf("recovered %d records, want 50", len(payloads))
	}

	// Numbering must continue where it left off.
	lsn, err := l2.Append(ctx, payload(50))
	if err != nil {
		t.Fatal(err)
	}
	if lsn != 51 {
		t.Fatalf("LSN after reopen = %d, want 51", lsn)
	}
}

func TestSegmentRotation(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{
		SyncMode:        SyncNever,
		MaxSegmentBytes: 512,
		CommitBytes:     1,
	})
	ctx := context.Background()

	const n = 200
	for i := range n {
		if _, err := l.Append(ctx, payload(i)); err != nil {
			t.Fatal(err)
		}
	}

	segs, err := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) < 2 {
		t.Fatalf("got %d segments, want rotation to have produced several", len(segs))
	}

	// Reading must cross segment boundaries transparently.
	lsns, payloads := readAll(t, l, 0)
	if len(payloads) != n {
		t.Fatalf("read %d records across %d segments, want %d", len(payloads), len(segs), n)
	}
	for i := range payloads {
		if !bytes.Equal(payloads[i], payload(i)) || lsns[i] != uint64(i+1) {
			t.Fatalf("record %d mismatched after rotation", i)
		}
	}

	// And so must a reader that starts in the middle of a later segment.
	lsns, payloads = readAll(t, l, 150)
	if len(payloads) != n-149 {
		t.Fatalf("mid-log read returned %d records, want %d", len(payloads), n-149)
	}
	if lsns[0] != 150 || !bytes.Equal(payloads[0], payload(149)) {
		t.Fatalf("mid-log read started at LSN %d with %q", lsns[0], payloads[0])
	}
}

func TestTruncateDropsConsumedSegments(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{SyncMode: SyncNever, MaxSegmentBytes: 512, CommitBytes: 1})
	ctx := context.Background()

	for i := range 200 {
		if _, err := l.Append(ctx, payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	before, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))

	if err := l.Truncate(150); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	after, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	if len(after) >= len(before) {
		t.Fatalf("Truncate removed no segments (%d -> %d)", len(before), len(after))
	}
	if got := l.FirstLSN(); got > 150 {
		t.Fatalf("FirstLSN = %d, truncation dropped records at or above the cutoff", got)
	}

	// Everything from the cutoff on must still be readable.
	lsns, _ := readAll(t, l, 150)
	if lsns[0] != 150 || lsns[len(lsns)-1] != 200 {
		t.Fatalf("after truncation the log spans %d..%d, want 150..200", lsns[0], lsns[len(lsns)-1])
	}

	// A reader asking for something already deleted must say so.
	if _, err := l.NewReader(1); !errors.Is(err, ErrTruncated) {
		t.Fatalf("NewReader(1) = %v, want ErrTruncated", err)
	}
}

// TestRecoverFromTornTail is the property that matters: whatever byte offset a
// crash lands on, reopening must succeed and return an uncorrupted prefix.
func TestRecoverFromTornTail(t *testing.T) {
	const n = 300
	rng := rand.New(rand.NewSource(1))

	for trial := range 40 {
		dir := t.TempDir()
		l, err := Open(dir, Options{SyncMode: SyncNever, CommitBytes: 1, MaxSegmentBytes: 1024})
		if err != nil {
			t.Fatal(err)
		}
		for i := range n {
			if _, err := l.Append(context.Background(), payload(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}

		// Chop the last segment at an arbitrary point, as a crash mid-write would.
		segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
		sort.Strings(segs)
		last := segs[len(segs)-1]
		st, err := os.Stat(last)
		if err != nil {
			t.Fatal(err)
		}
		cut := rng.Int63n(st.Size() + 1)
		if err := os.Truncate(last, cut); err != nil {
			t.Fatal(err)
		}

		l2, err := Open(dir, Options{SyncMode: SyncNever, CommitBytes: 1})
		if err != nil {
			t.Fatalf("trial %d: reopen after truncation at %d: %v", trial, cut, err)
		}
		lsns, payloads := readAll(t, l2, 0)
		if len(payloads) == 0 {
			l2.Close()
			continue
		}
		for i := range payloads {
			if lsns[i] != uint64(i+1) || !bytes.Equal(payloads[i], payload(i)) {
				t.Fatalf("trial %d (cut %d): record %d is LSN %d %q, want LSN %d %q",
					trial, cut, i, lsns[i], payloads[i], i+1, payload(i))
			}
		}
		// Appends must resume above the surviving prefix. They do not resume
		// immediately after it: LSNs the torn-off tail used may already be
		// downstream, and handing the same number to a different record would
		// break deduplication in the sink.
		next, err := l2.Append(context.Background(), payload(9999))
		if err != nil {
			t.Fatal(err)
		}
		if last := lsns[len(lsns)-1]; next <= last {
			t.Fatalf("trial %d (cut %d): LSN after recovery = %d, reusing a number at or below the surviving tail %d",
				trial, cut, next, last)
		}
		l2.Close()
	}
}

func TestBitFlipInsideTheLogIsRejected(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()

	segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	f, err := os.OpenFile(segs[0], os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt a payload byte inside record 11 (records are headerSize+16 bytes).
	stride := int64(headerSize + len(payload(0)))
	var b [1]byte
	off := stride*10 + headerSize + 2
	if _, err := f.ReadAt(b[:], off); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0x40
	if _, err := f.WriteAt(b[:], off); err != nil {
		t.Fatal(err)
	}
	f.Close()

	// Records 12-20 are intact and were acknowledged as durable, so this must
	// not be classified as a torn tail and silently truncated away.
	if _, err := Open(dir, Options{SyncMode: SyncAlways}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open over interior corruption = %v, want ErrCorrupt", err)
	}
}

func TestBrokenSegmentChainIsRejected(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SyncMode: SyncNever, MaxSegmentBytes: 512, CommitBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 200 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()

	segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	sort.Strings(segs)
	if len(segs) < 3 {
		t.Skipf("need at least 3 segments, got %d", len(segs))
	}
	if err := os.Remove(segs[1]); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(dir, Options{}); err == nil {
		t.Fatal("Open succeeded with a hole in the segment chain; LSNs would have silently shifted")
	}
}

func TestConcurrentAppendsAreUniqueAndComplete(t *testing.T) {
	l := open(t, t.TempDir(), Options{SyncInterval: time.Millisecond})

	const writers, each = 16, 200
	var wg sync.WaitGroup
	seen := make([][]uint64, writers)
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				lsn, err := l.Append(context.Background(), []byte(fmt.Sprintf("w%02d-%04d", w, i)))
				if err != nil {
					t.Errorf("writer %d: %v", w, err)
					return
				}
				seen[w] = append(seen[w], lsn)
			}
		}()
	}
	wg.Wait()

	all := map[uint64]bool{}
	for _, s := range seen {
		for _, lsn := range s {
			if all[lsn] {
				t.Fatalf("LSN %d handed out twice", lsn)
			}
			all[lsn] = true
		}
	}
	if len(all) != writers*each {
		t.Fatalf("got %d distinct LSNs, want %d", len(all), writers*each)
	}
	lsns, _ := readAll(t, l, 0)
	if len(lsns) != writers*each {
		t.Fatalf("log holds %d records, want %d", len(lsns), writers*each)
	}
}

func TestReaderFollowsWriter(t *testing.T) {
	l := open(t, t.TempDir(), Options{SyncMode: SyncAlways})
	ctx := context.Background()

	r, err := l.NewReader(0)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	if _, _, err := r.Next(); !errors.Is(err, ErrNoData) {
		t.Fatalf("Next on empty log = %v, want ErrNoData", err)
	}
	for i := range 5 {
		if _, err := l.Append(ctx, payload(i)); err != nil {
			t.Fatal(err)
		}
		lsn, p, err := r.Next()
		if err != nil {
			t.Fatalf("Next after append %d: %v", i, err)
		}
		if lsn != uint64(i+1) || !bytes.Equal(p, payload(i)) {
			t.Fatalf("tailing reader got LSN %d %q", lsn, p)
		}
		if _, _, err := r.Next(); !errors.Is(err, ErrNoData) {
			t.Fatalf("Next past the tail = %v, want ErrNoData", err)
		}
	}
}

func TestReaderAppendCannotOverwriteNextRecord(t *testing.T) {
	l := open(t, t.TempDir(), Options{SyncMode: SyncNever})
	if _, err := l.AppendBatch(context.Background(), [][]byte{[]byte("a"), []byte("b")}); err != nil {
		t.Fatal(err)
	}
	r, err := l.NewReader(1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	_, p, err := r.Next()
	if err != nil {
		t.Fatal(err)
	}
	if got := string(append(p, '!')); got != "a!" {
		t.Fatalf("first payload with suffix = %q", got)
	}
	if _, p, err := r.Next(); err != nil || string(p) != "b" {
		t.Fatalf("next payload = %q, %v, want b", p, err)
	}
}

func TestReaderReleasesOldSegmentWhenRotationWriteFails(t *testing.T) {
	var full atomic.Bool
	l := open(t, t.TempDir(), Options{
		SyncMode: SyncNever, MaxSegmentBytes: 10,
		WriteFunc: func(f *os.File, p []byte) (int, error) {
			if full.Load() {
				return 0, syscall.ENOSPC
			}
			return f.Write(p)
		},
	})
	ctx := context.Background()
	if _, err := l.Append(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	r, err := l.NewReader(1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, _, err := r.Next(); err != nil {
		t.Fatal(err)
	}
	full.Store(true)
	if _, err := l.Append(ctx, []byte("b")); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("write after rotation = %v, want ENOSPC", err)
	}
	if err := l.Truncate(2); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Next(); !errors.Is(err, ErrNoData) || r.f != nil {
		t.Fatalf("idle reader should release the removed file, f=%v, err=%v", r.f, err)
	}
	full.Store(false)
	if _, err := l.Append(ctx, []byte("b")); err != nil {
		t.Fatal(err)
	}
	if lsn, p, err := r.Next(); err != nil || lsn != 2 || string(p) != "b" {
		t.Fatalf("next record = %d, %q, %v, want 2, b", lsn, p, err)
	}
}

func TestDirectoryLockIsExclusive(t *testing.T) {
	if !lockEnforced {
		t.Skip("the directory lock is flock; other platforms leave single-writer to the caller")
	}
	dir := t.TempDir()
	l := open(t, dir, Options{})

	if _, err := Open(dir, Options{}); err == nil {
		t.Fatal("second Open succeeded; two writers would interleave records")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open after Close: %v", err)
	}
	l2.Close()
}

func TestRecordTooLarge(t *testing.T) {
	l := open(t, t.TempDir(), Options{MaxRecordBytes: 64})
	if _, err := l.Append(context.Background(), make([]byte, 65)); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("Append oversized = %v, want ErrRecordTooLarge", err)
	}
}

// errReader yields its bytes and then fails, standing in for storage that goes
// bad underneath a segment.
type errReader struct {
	data []byte
	err  error
}

func (r *errReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func TestMatchesChecksumPropagatesReadErrors(t *testing.T) {
	body := []byte("a record recovery never gets to the end of")
	crc := checksum(uint32(len(body)), body)
	length := uint32(len(body))

	failing := errors.New("input/output error")
	if ok, err := matchesChecksum(&errReader{data: body[:8], err: failing}, length, crc); ok || !errors.Is(err, failing) {
		t.Fatalf("matchesChecksum over a failing reader = (%v, %v), want (false, the read error): storage failing is not a torn tail", ok, err)
	}

	// A payload that merely ends early is an answer, not a failure: there is no
	// whole record there.
	if ok, err := matchesChecksum(&errReader{data: body[:8], err: io.EOF}, length, crc); ok || err != nil {
		t.Fatalf("matchesChecksum over a short payload = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := matchesChecksum(&errReader{data: body, err: io.EOF}, length, crc); !ok || err != nil {
		t.Fatalf("matchesChecksum over the whole record = (%v, %v), want (true, nil)", ok, err)
	}
}

func TestLoweredMaxRecordBytesIsRejected(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{MaxRecordBytes: 128})
	ctx := context.Background()
	for i := range 2 {
		if _, err := l.Append(ctx, bytes.Repeat([]byte("x"), 64)); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	before := segmentBytes(t, dir)

	if _, err := Open(dir, Options{MaxRecordBytes: 32}); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("Open below the size of the stored records = %v, want ErrRecordTooLarge; a config change must not decide what is a torn tail", err)
	}
	if after := segmentBytes(t, dir); after != before {
		t.Fatalf("the rejected Open left %d segment bytes, want the original %d: it must not touch the data it refuses to read", after, before)
	}

	l2 := open(t, dir, Options{MaxRecordBytes: 128})
	_, payloads := readAll(t, l2, 0)
	if len(payloads) != 2 {
		t.Fatalf("reopening at the original limit found %d records, want 2", len(payloads))
	}
}

// segmentBytes is the total size of the segment files in a log directory.
func segmentBytes(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	var total int64
	for _, e := range entries {
		if filepath.Ext(e.Name()) != segmentSuffix {
			continue
		}
		info, err := e.Info()
		if err != nil {
			t.Fatalf("stat %s: %v", e.Name(), err)
		}
		total += info.Size()
	}
	return total
}

func TestAppendRespectsContextCancellation(t *testing.T) {
	// A long sync interval means the append is still waiting when ctx expires.
	l := open(t, t.TempDir(), Options{SyncInterval: time.Hour})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if _, err := l.Append(ctx, payload(0)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Append = %v, want DeadlineExceeded", err)
	}
	// The record was staged, so Close must still commit it.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2 := open(t, l.dir, Options{})
	if _, payloads := readAll(t, l2, 0); len(payloads) != 1 {
		t.Fatalf("recovered %d records; a cancelled append must still be durable once committed", len(payloads))
	}
}

// A caller that gives up waiting needs to tell "undecided" from "failed", so it
// knows whether the records may still land. Await carries both: ErrPending for
// the distinction and the context error for callers matching on cancellation.
func TestAwaitReportsPendingOnCancel(t *testing.T) {
	l := open(t, t.TempDir(), Options{SyncInterval: time.Hour})
	c, err := l.AppendBatchAsync([][]byte{payload(0), payload(1)})
	if err != nil {
		t.Fatalf("AppendBatchAsync: %v", err)
	}
	if c.First != 1 || c.Last != 2 {
		t.Fatalf("Commit = {%d, %d}, want {1, 2}", c.First, c.Last)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = l.Await(ctx, c)
	if !errors.Is(err, ErrPending) {
		t.Fatalf("Await on an unfinished round = %v, want ErrPending", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Await = %v, must still match the context error it was given", err)
	}

	// Abandoning the wait does not abandon the records: Close commits them.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2 := open(t, l.dir, Options{})
	if _, payloads := readAll(t, l2, 0); len(payloads) != 2 {
		t.Fatalf("recovered %d records, want 2; an abandoned wait must not lose staged records", len(payloads))
	}
}

func TestCheckpointRoundTrip(t *testing.T) {
	dir := t.TempDir()
	got, err := ReadCheckpoint(dir)
	if err != nil || got != 0 {
		t.Fatalf("ReadCheckpoint on fresh dir = %d, %v; want 0, nil", got, err)
	}
	if err := WriteCheckpoint(dir, 4242); err != nil {
		t.Fatal(err)
	}
	if got, err = ReadCheckpoint(dir); err != nil || got != 4242 {
		t.Fatalf("ReadCheckpoint = %d, %v; want 4242, nil", got, err)
	}
}

func BenchmarkAppendSerial(b *testing.B) {
	for _, mode := range []struct {
		name string
		opts Options
	}{
		{"SyncAlways", Options{SyncMode: SyncAlways}},
		{"SyncPeriodic5ms", Options{SyncMode: SyncPeriodic, SyncInterval: 5 * time.Millisecond}},
		{"SyncNever", Options{SyncMode: SyncNever}},
	} {
		b.Run(mode.name, func(b *testing.B) {
			l, err := Open(b.TempDir(), mode.opts)
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()
			p := payload(0)
			ctx := context.Background()
			b.SetBytes(int64(len(p)))
			b.ResetTimer()
			for range b.N {
				if _, err := l.Append(ctx, p); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkAppendParallel(b *testing.B) {
	l, err := Open(b.TempDir(), Options{SyncMode: SyncPeriodic, SyncInterval: 2 * time.Millisecond})
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	p := payload(0)
	b.SetBytes(int64(len(p)))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			if _, err := l.Append(ctx, p); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkAppendBatch(b *testing.B) {
	for _, size := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("batch%d", size), func(b *testing.B) {
			l, err := Open(b.TempDir(), Options{SyncMode: SyncAlways})
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()
			batch := make([][]byte, size)
			for i := range batch {
				batch[i] = payload(i)
			}
			ctx := context.Background()
			b.SetBytes(int64(size * len(batch[0])))
			b.ResetTimer()
			for range b.N {
				if _, err := l.AppendBatch(ctx, batch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(size*b.N)/b.Elapsed().Seconds(), "records/s")
		})
	}
}

// TestCommitFailureRollsBackAndRecovers covers a full disk: the write lands
// partially and then fails, and the log has to shed the fragment, hand the
// error to the appender, and keep working once space comes back.
func TestCommitFailureRollsBackAndRecovers(t *testing.T) {
	dir := t.TempDir()
	var failing atomic.Bool

	opts := Options{SyncMode: SyncAlways}
	opts.WriteFunc = func(f *os.File, b []byte) (int, error) {
		if !failing.Load() {
			return f.Write(b)
		}
		// A short write followed by ENOSPC is what a full disk actually does.
		n, _ := f.Write(b[:len(b)/2])
		return n, syscall.ENOSPC
	}

	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := range 10 {
		if _, err := l.Append(ctx, payload(i)); err != nil {
			t.Fatalf("append %d before the disk filled: %v", i, err)
		}
	}

	failing.Store(true)
	if _, err := l.Append(ctx, payload(10)); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("Append on a full disk = %v, want ENOSPC surfaced to the caller", err)
	}

	// Space comes back. The log must carry on from where it left off.
	failing.Store(false)
	lsn, err := l.Append(ctx, payload(10))
	if err != nil {
		t.Fatalf("Append after space was freed: %v", err)
	}
	if lsn != 11 {
		t.Fatalf("LSN after rollback = %d, want 11; a failed commit must give its LSNs back", lsn)
	}

	lsns, payloads := readAll(t, l, 0)
	if len(payloads) != 11 {
		t.Fatalf("log holds %d records, want 11", len(payloads))
	}
	for i := range payloads {
		if lsns[i] != uint64(i+1) || !bytes.Equal(payloads[i], payload(i)) {
			t.Fatalf("record %d is LSN %d %q, want LSN %d %q", i, lsns[i], payloads[i], i+1, payload(i))
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// And the fragment must not have survived on disk either.
	l2 := open(t, dir, Options{})
	lsns, payloads = readAll(t, l2, 0)
	if len(payloads) != 11 {
		t.Fatalf("after reopen the log holds %d records, want 11", len(payloads))
	}
	for i := range payloads {
		if lsns[i] != uint64(i+1) || !bytes.Equal(payloads[i], payload(i)) {
			t.Fatalf("after reopen record %d is LSN %d %q", i, lsns[i], payloads[i])
		}
	}
}

func TestRepeatedCommitFailuresStayConsistent(t *testing.T) {
	dir := t.TempDir()
	var failing atomic.Bool
	opts := Options{SyncMode: SyncAlways}
	opts.WriteFunc = func(f *os.File, b []byte) (int, error) {
		if failing.Load() {
			return 0, syscall.ENOSPC
		}
		return f.Write(b)
	}
	l := open(t, dir, opts)
	ctx := context.Background()

	want := 0
	for round := range 20 {
		failing.Store(round%2 == 1)
		_, err := l.Append(ctx, payload(want))
		if round%2 == 1 {
			if !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("round %d: got %v, want ENOSPC", round, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		want++
	}

	lsns, payloads := readAll(t, l, 0)
	if len(payloads) != want {
		t.Fatalf("log holds %d records, want %d", len(payloads), want)
	}
	for i := range payloads {
		if lsns[i] != uint64(i+1) || !bytes.Equal(payloads[i], payload(i)) {
			t.Fatalf("record %d is LSN %d %q, want LSN %d %q", i, lsns[i], payloads[i], i+1, payload(i))
		}
	}
}

func TestRolledBackCommitIsNotReportedDurable(t *testing.T) {
	dir := t.TempDir()
	var failing atomic.Bool
	opts := Options{SyncMode: SyncAlways}
	opts.WriteFunc = func(f *os.File, b []byte) (int, error) {
		if failing.Load() {
			return 0, syscall.ENOSPC
		}
		return f.Write(b)
	}
	l := open(t, dir, opts)
	ctx := context.Background()

	// One healthy append claims the block of LSNs, so nothing below writes the
	// reservation again while the disk is "full".
	if _, err := l.Append(ctx, []byte("first")); err != nil {
		t.Fatalf("Append before the disk filled: %v", err)
	}

	failing.Store(true)
	lost, err := l.AppendBatchAsync([][]byte{[]byte("lost")})
	if err != nil {
		t.Fatalf("staging the doomed record: %v", err)
	}
	// Let the round fail and hand its LSNs back before anything else is staged,
	// so the replacement lands in a round of its own.
	deadline := time.Now().Add(5 * time.Second)
	for {
		l.mu.Lock()
		rolledBack := l.nextLSN == lost.First && len(l.pending) == 0
		l.mu.Unlock()
		if rolledBack {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the failed commit round never rolled back")
		}
		time.Sleep(time.Millisecond)
	}

	failing.Store(false)
	lsn, err := l.Append(ctx, []byte("replacement"))
	if err != nil {
		t.Fatalf("Append after space came back: %v", err)
	}
	if lsn != lost.First {
		t.Fatalf("replacement got LSN %d, want the discarded %d: without the reuse this test proves nothing", lsn, lost.First)
	}

	// The waiter arrives only now, with its LSN already durable — but durable as
	// somebody else's record.
	if err := l.Await(ctx, lost); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("Await on a rolled-back commit = %v, want ENOSPC: LSN %d names the replacement now", err, lost.First)
	}

	_, payloads := readAll(t, l, 0)
	if len(payloads) != 2 || !bytes.Equal(payloads[1], []byte("replacement")) {
		t.Fatalf("log holds %q, want the first record and the replacement", payloads)
	}
}

func TestTruncateRetriesAfterRemoveFailure(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir := t.TempDir()
	l := open(t, dir, Options{MaxSegmentBytes: 64})
	for i := 0; i < 20; i++ {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}

	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	err := l.Truncate(15)
	if err == nil {
		os.Chmod(dir, 0o755)
		t.Fatal("Truncate succeeded despite an unwritable directory")
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}

	before, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	if err := l.Truncate(15); err != nil {
		t.Fatalf("Truncate retry: %v", err)
	}
	after, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	if len(after) >= len(before) {
		t.Fatalf("retry removed nothing: %d segments before, %d after", len(before), len(after))
	}

	// The surviving records must still read back.
	lsns, _ := readAll(t, l, 15)
	if len(lsns) == 0 || lsns[0] != 15 {
		t.Fatalf("read from 15 gave lsns %v", lsns)
	}
}

// A machine crash can take back writes the operating system had not flushed,
// leaving a log shorter than the LSNs it had already handed out. Those numbers
// may name records the sink has seen and the checkpoint says were delivered, so
// recovery must never attach them to a different record.
func TestLostTailDoesNotReuseLSNs(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SyncMode: SyncNever, CommitBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 50 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	handedOut := l.DurableLSN()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// The machine crash: records the operating system had not flushed go away,
	// while the reservation, which is fsynced, does not.
	segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	sort.Strings(segs)
	lastSeg := segs[len(segs)-1]
	st, err := os.Stat(lastSeg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(lastSeg, st.Size()/3); err != nil {
		t.Fatal(err)
	}

	l2 := open(t, dir, Options{SyncMode: SyncNever, CommitBytes: 1})
	survived, _ := readAll(t, l2, 0)
	if len(survived) == 0 || uint64(len(survived)) >= handedOut {
		t.Fatalf("test did not lose a tail: %d of %d records survived", len(survived), handedOut)
	}
	lsn, err := l2.Append(context.Background(), payload(999))
	if err != nil {
		t.Fatalf("Append after recovery: %v", err)
	}
	if lsn <= handedOut {
		t.Fatalf("LSN after recovery = %d, reusing a number already handed out (up to %d)", lsn, handedOut)
	}

	// The gap must not hide the records that follow it from a reader, including
	// one starting inside the gap itself.
	for _, from := range []uint64{0, survived[len(survived)-1] + 1} {
		lsns, _ := readAll(t, l2, from)
		if len(lsns) == 0 || lsns[len(lsns)-1] != lsn {
			t.Fatalf("reader from %d ended at %v, want it to reach the record at %d", from, lsns, lsn)
		}
	}
}

// The gap recovery leaves must not be confused with a segment that has gone
// missing, which really would renumber every record after it.
func TestMissingSegmentIsStillRejectedAcrossAGap(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SyncMode: SyncNever, MaxSegmentBytes: 256, CommitBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	sort.Strings(segs)
	if len(segs) < 3 {
		t.Fatalf("want several segments, got %d", len(segs))
	}
	// Chop the tail so reopening leaves a legitimate gap, and delete a middle
	// segment so the run also contains an illegitimate one.
	st, _ := os.Stat(segs[len(segs)-1])
	if err := os.Truncate(segs[len(segs)-1], st.Size()/2); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(segs[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{SyncMode: SyncNever}); err == nil {
		t.Fatal("Open accepted a log with a segment missing from the middle")
	}
}

// Losing every segment file while the reservation survives — a deletion or a
// damaged filesystem, not the ordinary crash — must still leave a log that
// works. Recovery numbers above the reservation, and the span below it is a gap
// that names nothing rather than records that were truncated away.
func TestTotalSegmentLossStillYieldsAWorkingLog(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SyncMode: SyncNever, CommitBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	handedOut := l.DurableLSN()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	for _, s := range segs {
		if err := os.Remove(s); err != nil {
			t.Fatal(err)
		}
	}

	l2 := open(t, dir, Options{SyncMode: SyncNever, CommitBytes: 1})
	// A reader positioned where the checkpoint left it is below the new base and
	// must step up to it, not report ErrTruncated.
	r, err := l2.NewReader(1)
	if err != nil {
		t.Fatalf("NewReader(1) after total segment loss: %v", err)
	}
	r.Close()

	lsn, err := l2.Append(context.Background(), payload(99))
	if err != nil {
		t.Fatalf("Append after total segment loss: %v", err)
	}
	if lsn <= handedOut {
		t.Fatalf("LSN after total segment loss = %d, reusing a number already handed out (up to %d)", lsn, handedOut)
	}
	lsns, payloads := readAll(t, l2, 0)
	if len(payloads) != 1 || lsns[0] != lsn {
		t.Fatalf("read back %v, want just the record at %d", lsns, lsn)
	}
}

// A rotation that fails after creating the next segment must not leave the file
// behind: the retry asks for the same name, and O_EXCL would make one bad write
// permanent.
func TestFailedRotationCanBeRetried(t *testing.T) {
	dir := t.TempDir()
	var failing atomic.Bool
	opts := Options{SyncMode: SyncAlways, MaxSegmentBytes: 128, CommitBytes: 1}
	// Rotation creates the next segment and then fsyncs the one it is leaving.
	// Failing that fsync is what strands the new file.
	opts.SyncFunc = func(f *os.File) error {
		if failing.Load() {
			return syscall.ENOSPC
		}
		return f.Sync()
	}
	l := open(t, dir, opts)

	ctx := context.Background()
	for i := range 10 {
		if _, err := l.Append(ctx, payload(i)); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	before, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	if len(before) < 2 {
		t.Fatalf("want rotation to have happened, got %d segments", len(before))
	}

	failing.Store(true)
	for i := 10; i < 20; i++ {
		if _, err := l.Append(ctx, payload(i)); err == nil {
			t.Fatalf("Append %d succeeded while every fsync was failing", i)
		}
	}
	failing.Store(false)

	// The log must still be able to rotate and accept records: the segment the
	// failed rotation created has to be gone, or O_EXCL rejects it forever.
	for i := 20; i < 40; i++ {
		if _, err := l.Append(ctx, payload(i)); err != nil {
			t.Fatalf("Append %d after the disk came back: %v; a failed rotation left its segment behind", i, err)
		}
	}
}

// Recovery opens an empty segment above the reservation. Its position in the
// numbering is not a record, and a later reopen must not mistake it for one: a
// log that claims records nobody can read leaves every reader waiting for them.
func TestReopeningAnUnusedRecoverySegmentKeepsDurableHonest(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SyncMode: SyncNever, CommitBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	sort.Strings(segs)
	st, err := os.Stat(segs[len(segs)-1])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(segs[len(segs)-1], st.Size()/3); err != nil {
		t.Fatal(err)
	}

	// This reopen creates the empty segment; nothing is written into it.
	l2, err := Open(dir, Options{SyncMode: SyncNever, CommitBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	lsns, _ := readAll(t, l2, 0)
	survived := lsns[len(lsns)-1]
	if got := l2.DurableLSN(); got != survived {
		t.Fatalf("DurableLSN = %d but the last record anyone can read is %d", got, survived)
	}
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}

	l3 := open(t, dir, Options{SyncMode: SyncNever, CommitBytes: 1})
	if got := l3.DurableLSN(); got != survived {
		t.Fatalf("DurableLSN = %d after reopening an unused recovery segment, want %d: its position in the numbering was counted as durable records", got, survived)
	}
	if got, _ := readAll(t, l3, 0); uint64(len(got)) != survived {
		t.Fatalf("read back %d records, want the %d that survived", len(got), survived)
	}
}

// O_EXCL keeps a segment holding records from being reopened as a new one, but
// it also means a file left behind by a failed attempt would block that name for
// good. An empty one is cleared out of the way; anything with bytes in it is not.
func TestCreateSegmentClearsAnOrphanButNotARealSegment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, segmentName(7, 6))

	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := createSegment(dir, 7, 6)
	if err != nil {
		t.Fatalf("createSegment over an empty orphan: %v; the name stays blocked and the log can never rotate", err)
	}
	s.f.Close()

	if err := os.WriteFile(path, []byte("a record lives here"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := createSegment(dir, 7, 6); err == nil {
		t.Fatal("createSegment took over a segment that holds data")
	}
}

// The log holds whatever the application buffers, so nothing it creates may be
// readable by anyone but the owner. Umask only ever removes bits, so the check
// holds whatever umask the test runs under.
func TestCreatedFilesAreOwnerOnly(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")
	l, err := Open(dir, Options{SyncMode: SyncAlways, MaxSegmentBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 { // enough to rotate several times
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := WriteCheckpoint(dir, 5); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if perm := st.Mode().Perm(); perm&0o077 != 0 {
		t.Fatalf("log directory has mode %v, want no group or other access", perm)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var segments int
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		if perm := info.Mode().Perm(); perm&0o077 != 0 {
			t.Errorf("%s has mode %v, want no group or other access", e.Name(), perm)
		}
		if _, _, ok := parseSegmentName(e.Name()); ok {
			segments++
		}
	}
	if segments < 2 {
		t.Fatalf("found %d segments, want rotation to have created several", segments)
	}
}

// Two consecutive crashes (or salvages) can leave an empty segment with its own
// gap ahead of a later populated segment. The reader must step across every
// empty gap segment rather than stalling at the first one or reporting
// ErrTruncated once the segment before the gap is deleted.
func TestReaderStepsAcrossConsecutiveEmptyGapSegments(t *testing.T) {
	dir := t.TempDir()
	reserve := func(lsn uint64) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, reservedName), fmt.Appendf(nil, "%d\n", lsn), fileMode); err != nil {
			t.Fatal(err)
		}
	}

	l, err := Open(dir, Options{SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// First crash gap: creates empty segment [101, prevEnd=5].
	reserve(100)
	l2, err := Open(dir, Options{SyncMode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}

	// Second crash gap before anything landed in [101]: creates [201, prevEnd=100].
	reserve(200)
	l3 := open(t, dir, Options{SyncMode: SyncAlways})
	last, err := l3.Append(context.Background(), payload(99))
	if err != nil {
		t.Fatal(err)
	}
	if last != 201 {
		t.Fatalf("appended LSN = %d, want 201", last)
	}

	// Reader starting at 1 must read 1..5 and then cross the empty gap segment to 201.
	r, err := l3.NewReader(1)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for i := range 5 {
		lsn, _, err := r.Next()
		if err != nil || lsn != uint64(i+1) {
			t.Fatalf("record %d: got (%d, %v), want (%d, nil)", i, lsn, err, i+1)
		}
	}
	// Truncate Seg1 away while r is sitting at LSN 6 (the start of the first gap).
	if err := l3.Truncate(6); err != nil {
		t.Fatal(err)
	}
	lsn, p, err := r.Next()
	if err != nil {
		t.Fatalf("Next after truncating segment before consecutive gaps: %v", err)
	}
	if lsn != 201 || !bytes.Equal(p, payload(99)) {
		t.Fatalf("got (%d, %q), want (201, %q)", lsn, p, payload(99))
	}
}

// A corrupt length field above MaxRecordBytes in the last segment with more
// than a record's worth of bytes after it is interior damage, not a torn final
// header, so Open must refuse it with ErrCorrupt (and Salvage must cut it).
func TestCorruptLengthBeyondMaxRecordBytesIsRejectedNotTruncated(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SyncMode: SyncAlways, MaxRecordBytes: 64}
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	if len(segs) != 1 {
		t.Fatalf("got %d segments, want 1", len(segs))
	}
	f, err := os.OpenFile(segs[0], os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Flip the high byte of record 0's length so it far exceeds MaxRecordBytes.
	if _, err := f.WriteAt([]byte{0x10}, 3); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()

	if _, err := Open(dir, opts); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open without Salvage = %v, want ErrCorrupt", err)
	}

	var salvaged int
	opts.Salvage = func(s Salvage) {
		salvaged++
		if s.Offset != 0 || !errors.Is(s.Cause, ErrCorrupt) {
			t.Errorf("unexpected salvage report: %+v", s)
		}
	}
	l2 := open(t, dir, opts)
	if salvaged != 1 {
		t.Fatalf("Salvage called %d times, want 1", salvaged)
	}
	if got := l2.DurableLSN(); got != 0 {
		t.Fatalf("DurableLSN = %d after salvaging at offset 0, want 0", got)
	}
}

func TestConcurrentTruncateIsSafe(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{SyncMode: SyncNever, MaxSegmentBytes: 64, CommitBytes: 1})
	const total = 100
	for i := range total {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for upto := uint64(1); upto <= 60; upto += 5 {
				if err := l.Truncate(upto); err != nil {
					t.Errorf("Truncate(%d): %v", upto, err)
				}
			}
		})
	}
	wg.Wait()

	lsns, payloads := readAll(t, l, 60)
	if len(lsns) != total-59 {
		t.Fatalf("read %d records from 60, want %d", len(lsns), total-59)
	}
	for i, lsn := range lsns {
		wantLSN := uint64(60 + i)
		if lsn != wantLSN || !bytes.Equal(payloads[i], payload(int(wantLSN-1))) {
			t.Fatalf("record %d = (%d, %q), want (%d, %q)", i, lsn, payloads[i], wantLSN, payload(int(wantLSN-1)))
		}
	}
}

func TestReaderSkipToDetectsCorruptHeader(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{SyncMode: SyncAlways, MaxRecordBytes: 64})
	for i := range 5 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}

	// Corrupt record 0's length after the log is already open.
	segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	f, err := os.OpenFile(segs[0], os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff}, 3); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()

	r, err := l.NewReader(3)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, _, err := r.Next(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Next with corrupt skipped header = %v, want ErrCorrupt", err)
	}
}

func TestBrokenSegmentChainWrapsErrCorrupt(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{SyncMode: SyncNever, MaxSegmentBytes: 64, CommitBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 30 {
		if _, err := l.Append(context.Background(), payload(i)); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()

	segs, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	sort.Strings(segs)
	if len(segs) < 3 {
		t.Fatalf("need at least 3 segments, got %d", len(segs))
	}
	if err := os.Remove(segs[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open with missing middle segment = %v, want ErrCorrupt", err)
	}
}

func TestWriteReservedCleansUpTmpOnFailure(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{
		SyncMode: SyncAlways,
		WriteFunc: func(f *os.File, b []byte) (int, error) {
			if filepath.Base(f.Name()) == reservedName+".tmp" {
				return 0, errors.New("injected write error")
			}
			return f.Write(b)
		},
	})
	if _, err := l.Append(context.Background(), []byte("x")); err == nil {
		t.Fatal("Append succeeded despite reservation write error")
	}
	if _, err := os.Stat(filepath.Join(dir, reservedName+".tmp")); !os.IsNotExist(err) {
		t.Fatalf("RESERVED.tmp was left behind after a failed write: %v", err)
	}
}
