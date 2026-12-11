# better-batch

A Go library for high-throughput ingest with a durable buffer. Write single events in, get
batches out, survive a crash, and decide for yourself what happens when the sink can't keep
up.

```go
buf, err := batch.Open[Event](dir, sink, codec)
buf.Write(ctx, event)   // returns once the event is durable
```

It is a **library**, not a daemon and not a broker. The daemon slot is taken by the
OpenTelemetry Collector and Vector; this is the thing you embed in the process that is
already producing the events. If you need multiple processes or hosts to share one buffer,
use NATS or Kafka.

No dependencies outside the standard library.

## Install

```sh
go get github.com/elqsar/better-batch
```

```go
import batch "github.com/elqsar/better-batch"
```

## Quick start

```go
type Event struct {
    Name string
    N    int
}

sink := batch.SinkFunc[Event](func(ctx context.Context, b batch.Batch[Event]) error {
    return db.InsertAll(ctx, b.Records) // nil means "safely downstream, forget them"
})

buf, err := batch.Open[Event]("/var/lib/myapp/events", sink, batch.JSONCodec[Event]{},
    batch.WithFlush(1000, 4<<20, time.Second),          // batch at 1000 records, 4 MiB, or 1s
    batch.WithCapacity(1_000_000, 1<<30),               // cap the unflushed backlog
    batch.WithOnFull(batch.BlockThenDropOldest(5*time.Second)),
)
if err != nil {
    return err
}
defer buf.Close(ctx) // drains what is buffered before returning

for e := range events {
    if err := buf.Write(ctx, e); err != nil {
        return err
    }
}
```

## How it works

```
Write(ctx, T) ──► encode ──► [ WAL: segmented append-only log ] ──► returns
                                        │
                                   read cursor
                                        │
                                        ▼
                              [ batcher: count/bytes/time ]
                                        │
                                        ▼
                              Sink.Flush(ctx, Batch[T])
                                        │
                                   on success
                                        ▼
                            checkpoint (low-water mark) ──► segment deletion
```

Three goroutines: yours, one that group-commits appends to disk, one that reads the log,
assembles batches and drives the sink.

## Delivery semantics

**At-least-once, and only that.** `Write` returns once the record is committed to the log.
The checkpoint advances only after `Sink.Flush` returns nil. A crash between those two
points replays the batch.

There is no exactly-once mode, because it isn't achievable without the sink's cooperation.
What you get instead is a stable identity per **record**: `Batch.ID` is the log sequence
number of the batch's first record, and a batch always holds consecutive records, so
record `i` is `b.ID + i`. That number names one record for the life of the buffer
directory — across retries, across restarts, and across a crash that loses the log's tail.

The numbering starts at 1 in every new directory, so the number alone is not enough once
the destination outlives the directory or is shared with other buffers. `Batch.LogID`
covers that: a random identity, fixed while the numbering is, and replaced when the
directory starts over from nothing — deleted and recreated, or emptied. Together the two
name one record anywhere. Give a sink with idempotency keys or a transactional destination
that pair and you get effectively-once:

```go
sink := batch.SinkFunc[Event](func(ctx context.Context, b batch.Batch[Event]) error {
    rows := make([]Row, len(b.Records))
    for i, e := range b.Records {
        // Same key on every retry and after a crash, so the destination can dedupe,
        // and a different one if the directory is ever recreated.
        rows[i] = Row{Log: b.LogID, Seq: b.ID + uint64(i), Event: e}
    }
    return db.InsertIdempotent(ctx, rows)
})
```

**Deduplicate by record, not by batch.** Batch boundaries are not stable: after a restart
the same records can be regrouped, so a batch that was delivered as `{ID: 1, 5 records}`
may come back as `{ID: 1, 10 records}`. A sink that skips the whole batch because it has
seen ID 1 would silently discard the five records it had not. Record keys do not have this
problem, which is why they are the unit to deduplicate on.

## Durability

The columns are about writes that have **returned**. A write still in flight can always be
lost by a crash, in every mode.

| Mode | `Write` returns when | Process crash | Machine crash |
| --- | --- | --- | --- |
| `SyncPeriodic` (default, 5ms) | the record is fsynced, after waiting up to the interval for company | nothing lost | nothing lost |
| `SyncAlways` | the record is fsynced, with no wait | nothing lost | nothing lost |
| `SyncNever` | the record is in the page cache | nothing lost | recent writes lost |

`SyncPeriodic` and `SyncAlways` differ in latency and fsync count, not in what survives:
the interval is how long a write waits so that concurrent writes can share one fsync. It is
not a loss window — `Write` does not return until its own record is durable.

```go
batch.WithSync(batch.SyncAlways, 0)
```

`SyncNever` is the fast mode and still survives process death, because the page cache
outlives the process. Only a machine crash loses anything.

**Throughput is records-per-commit-round divided by fsync latency.** The levers are more
concurrent writers, or `WriteBatch`:

```go
buf.WriteBatch(ctx, e1, e2, e3) // one commit round, one fsync, one capacity decision
```

A single goroutine calling `Write` in a loop cannot go faster than the device — there is
only ever one record pending, so there is nothing for group commit to amortise.

### When a write's context expires

A record is staged before it is committed, and staging is not reversible. If `ctx` expires
in between, the record still lands. `Write` says so with `ErrUncertain`:

```go
switch err := buf.Write(ctx, e); {
case err == nil:
case errors.Is(err, batch.ErrUncertain):
    // Staged, and probably delivered. Retrying is safe but produces a
    // duplicate, which at-least-once already allows.
case err != nil:
    // Not written.
}
```

A `ctx` that is already done when `Write` is called is a different case: nothing has been
staged, so `Write` returns the context's own error and writes nothing.

The wrapped context error is preserved, so `errors.Is(err, context.DeadlineExceeded)` still
works. The buffer settles its own accounting in the background either way — the backlog
figures in `Stats()` stay exact whichever way the commit round goes.

## Backpressure

Full is a policy decision, not a constant. Every built-in is one line:

| Policy | Behaviour |
| --- | --- |
| `Block()` (default) | wait for the sink to catch up; propagates backpressure to the producer |
| `Reject()` | fail the write with `ErrFull` |
| `DropNewest()` | discard the incoming write, count it |
| `DropOldest()` | discard the head of the backlog to make room |
| `BlockThenDropOldest(d)` | block while the backlog is fresher than `d`, then shed |

`BlockThenDropOldest`'s `d` is a staleness budget for the **backlog**, not a per-write
timeout: a write arriving at a backlog that is already stale sheds straight away instead of
blocking for `d` first. That is deliberate — with a per-write timer, a sustained outage
makes every write wait out the full `d` before shedding, so the producer runs at one write
per `d`, which is the collapse the policy exists to prevent. If you want a deadline that
belongs to the write, `State.Waited` is it.

The same path handles a full **disk**, distinguished by `State.DiskFull`. Writes then fail
with `ErrDiskFull` under `Reject`, and the buffer stays usable: space comes back as the sink
drains and segments are truncated.

A write larger than the whole configured capacity is not a backpressure question at all: no
amount of draining could admit it, so it fails immediately with `ErrTooLarge` under every
policy rather than blocking for space that cannot exist.

Custom policies see everything they need to shed intelligently:

```go
batch.WithOnFull(batch.PolicyFunc(func(ctx context.Context, s batch.State) batch.Decision {
    switch {
    case s.DiskFull:
        return batch.DecisionReject      // nothing local can fix this quickly
    case s.SinkFailures > 10:
        return batch.DecisionDropOldest  // the destination is down, keep fresh data
    case s.OldestAge > time.Minute:
        return batch.DecisionDropOldest  // this backlog is too stale to be worth sending
    case s.Waited > 10*time.Second:
        return batch.DecisionDropOldest  // this write in particular has waited long enough
    default:
        return batch.DecisionBlock
    }
}))
```

`DropOldest` drops records still in the log one at a time, but a batch already handed to the
sink can only be abandoned whole, so under a failing sink it may discard more than strictly
necessary.

## Retries and dead letters

By default a failed flush retries forever with exponential backoff and jitter — a durable
buffer that drops data on a transient outage is not doing its job. To bound it:

```go
batch.WithRetry(batch.Backoff{Initial: 100 * time.Millisecond, Max: 30 * time.Second}, 10),
batch.WithDeadLetter[Event](deadLetterSink),
```

With a positive attempt limit and no dead-letter sink, exhausted batches are dropped and
counted (`ReasonRetriesExhausted`).

The dead-letter sink is retried in turn — three attempts on the same ladder by default. It is
where records go to survive, so one transient failure should not be the end of them; but a
dead-letter sink that is also down must not wedge the pipeline behind it, so unlike
`WithRetry` this is bounded by default:

```go
batch.WithDeadLetterRetry(batch.Backoff{Initial: time.Second}, 5), // 0 retries forever
```

### Not every error deserves a retry

Retrying forever is right for a destination having a problem and wrong for one giving a
verdict, and one setting cannot serve both. A batch the destination will never accept — a
malformed record, a schema violation, a 400 — otherwise retries until something gives:
it holds its delivery slot, so with the default `MaxInFlight` of 1 nothing else is
delivered; its records are never acknowledged, so the low-water mark cannot move and the
capacity behind it is never released; and the writers fill the buffer and park. One bad
batch stops the application. Bounding the attempts instead only moves the problem onto the
outage, which now dead-letters records that would have succeeded.

A sink written for this package says so in the error it returns, and needs no configuration:

```go
return fmt.Errorf("row exceeds column width: %w", batch.ErrPermanent)  // dead-letter it
return batch.RetryAfter(retryAfter(resp), errThrottled)                // come back in 30s
```

A sink returning somebody else's error type is classified from the outside:

```go
batch.WithOnSinkError(func(f batch.SinkFailure) batch.RetryDecision {
    var e *googleapi.Error
    if !errors.As(f.Err, &e) {
        return batch.RetryDecision{}  // unrecognised: retry on the ladder
    }
    switch {
    case e.Code == 401 || e.Code == 403:
        // The destination is wrong, not the batch. Stop and keep everything:
        // dead-lettering the backlog over a credential a restart fixes would
        // empty it into the quarantine.
        return batch.RetryDecision{Action: batch.FailBuffer}
    case e.Code == 429:
        return batch.RetryDecision{After: retryAfter(e)}
    case e.Code >= 400 && e.Code < 500:
        return batch.RetryDecision{Action: batch.DeadLetterBatch}
    default:
        return batch.RetryDecision{}  // 5xx: the destination is having a bad day
    }
})
```

| Action | What happens |
| --- | --- |
| `RetryBatch` (zero value) | retry on the configured ladder, up to the attempt limit |
| `DeadLetterBatch` | stop asking; to the dead-letter sink, or dropped and counted |
| `FailBuffer` | stop the buffer; nothing is disposed of and the next `Open` replays it |

`RetryDecision.After` replaces the backoff for one attempt and does not stop the attempt
limit counting, so a destination that keeps asking for more time still runs out of tries.
The handler never sees an error caused by `Close` cancelling delivery — that error is the
shutdown talking, not the sink's verdict, and disposing of records on it is a bug the buffer
has had once already.

## Connectors

Ready-made sinks live in modules of their own, so their client libraries reach only the
programs that import them and the core stays free of dependencies.

| Destination | Module | |
|---|---|---|
| ClickHouse | `github.com/elqsar/better-batch/clickhouse` | [README](clickhouse/README.md) |

---

# Observability

Two mechanisms, split along a deliberate line:

- **`Stats()`** for things that *are* — backlog depth, pending bytes, checkpoint position,
  consecutive sink failures. Poll it for gauges.
- **`Observer`** for things that *happen* — writes, flush attempts, drops, backpressure
  decisions, checkpoints. Register callbacks for counters and histograms.

The library depends on no metrics package. You wire it to yours.

## The Observer

Every field is optional; a nil field is skipped, so an Observer that fills in one hook costs
nothing for the rest.

```go
type Observer struct {
    OnWrite        func(records, bytes int)
    OnFlush        func(FlushInfo)
    OnDrop         func(records int, reason DropReason)
    OnDeadLetter   func(records int)
    OnBackpressure func(State, Decision)
    OnCheckpoint   func(lsn uint64)
}
```

| Hook | Fires | Good for |
| --- | --- | --- |
| `OnWrite` | once per accepted `Write`/`WriteBatch` | ingest rate, bytes/sec |
| `OnFlush` | after **every** sink attempt, success or failure | flush latency histogram, error rate, retry rate |
| `OnDrop` | records discarded and never delivered | data-loss alerting, split by `DropReason` |
| `OnDeadLetter` | a batch the dead-letter sink accepted | dead-letter rate |
| `OnBackpressure` | each time the policy is consulted | how often you are saturated, and what you did |
| `OnCheckpoint` | the low-water mark was persisted | replay window, progress |

`FlushInfo` carries `ID`, `Records`, `Bytes`, `Attempt`, `DeadLetter`, `Duration` and `Err`.
Because it fires on failures too, one hook gives you both the latency histogram and the error
counter. `DeadLetter` is true for attempts against the dead-letter sink, which get their own
`Attempt` count starting from 1 — split on it, or a dead-letter sink stuck retrying reads as
primary-sink latency.

`DropReason` is `ReasonPolicy`, `ReasonDecode`, or `ReasonRetriesExhausted`, and both it and
`Decision` implement `String()` so they drop straight into a metric label.

### Which goroutine a callback runs on

Not the buffer's own, necessarily — whichever one reached the event, and never holding a lock
of the buffer's:

| Hook | Runs on |
| --- | --- |
| `OnWrite` | the caller's `Write`/`WriteBatch` goroutine (or a background one after `ErrUncertain`) |
| `OnBackpressure` | the caller's goroutine, inside `Write` |
| `OnFlush`, `OnDeadLetter` | a delivery goroutine |
| `OnDrop` | the flusher, a delivery, or the caller — depending on what dropped the records |
| `OnCheckpoint` | the checkpointer, or whichever goroutine called `Close` |

Two things follow, and both are easy to get wrong.

**Blocking in a callback blocks that goroutine.** From the flusher it stops the pipeline. From
a delivery it also holds one of the `MaxInFlight` slots, so at the default of 1 it stops the
flusher too. And it defeats `Close`'s context: `Close` waits for writers and deliveries
unconditionally, because closing the log while the flusher is still reading it would be worse
than waiting.

**Calling back into the `Buffer` deadlocks, with one exception.** `Stats()` is safe from any
callback. `Write`, `Flush` and `Close` are not — a batch's capacity and its place in the
low-water mark are released only *after* the callback returns, so a hook that waits on either
is waiting on itself. `OnFlush` calling `Write` against a full buffer is a hard deadlock under
the default settings.

### Lifting both restrictions

`WithAsyncObserver(o, queue)` runs the callbacks on a goroutine of the buffer's own:

```go
batch.WithAsyncObserver(observer(), 1024)
```

A hook may then block, and may call back into the `Buffer` freely. The price is that events
are dropped rather than queued without bound when a hook cannot keep up.
`Stats().ObserverDropped` counts them, so a hook that is too slow shows up as missing metrics
instead of missing throughput. It also counts hooks that panicked, inline or not: a panicking
hook is recovered rather than crashing the process.

It does not apply to `Policy.OnFull`, `WithOnSinkError` or `WithOnDecodeFailure`: the buffer
acts on what those return, so they stay synchronous and the warnings above still hold for them.

## Prometheus

Complete and copy-pasteable, with `prometheus/client_golang`:

```go
package myapp

import (
    "context"
    "time"

    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promauto"

    batch "github.com/elqsar/better-batch"
)

var (
    recordsWritten = promauto.NewCounter(prometheus.CounterOpts{
        Name: "events_buffer_records_written_total",
        Help: "Records accepted by the buffer.",
    })
    bytesWritten = promauto.NewCounter(prometheus.CounterOpts{
        Name: "events_buffer_bytes_written_total",
        Help: "Encoded bytes accepted by the buffer.",
    })
    flushDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
        Name:    "events_buffer_flush_duration_seconds",
        Help:    "Duration of one sink flush attempt.",
        Buckets: prometheus.DefBuckets,
    }, []string{"outcome"})
    flushRetries = promauto.NewCounter(prometheus.CounterOpts{
        Name: "events_buffer_flush_retries_total",
        Help: "Flush attempts after the first for the same batch.",
    })
    recordsDropped = promauto.NewCounterVec(prometheus.CounterOpts{
        Name: "events_buffer_records_dropped_total",
        Help: "Records discarded and never delivered.",
    }, []string{"reason"})
    recordsDeadLettered = promauto.NewCounter(prometheus.CounterOpts{
        Name: "events_buffer_records_dead_lettered_total",
    })
    backpressure = promauto.NewCounterVec(prometheus.CounterOpts{
        Name: "events_buffer_backpressure_total",
        Help: "Backpressure policy invocations by decision.",
    }, []string{"decision", "disk_full"})

    // Gauges, filled in from Stats below.
    pendingRecords = promauto.NewGauge(prometheus.GaugeOpts{
        Name: "events_buffer_pending_records",
    })
    pendingBytes = promauto.NewGauge(prometheus.GaugeOpts{
        Name: "events_buffer_pending_bytes",
    })
    oldestAge = promauto.NewGauge(prometheus.GaugeOpts{
        Name: "events_buffer_oldest_record_age_seconds",
    })
    sinkFailures = promauto.NewGauge(prometheus.GaugeOpts{
        Name: "events_buffer_consecutive_sink_failures",
    })
    checkpointLSN = promauto.NewGauge(prometheus.GaugeOpts{
        Name: "events_buffer_checkpoint_lsn",
    })
)

func observer() batch.Observer {
    return batch.Observer{
        OnWrite: func(records, bytes int) {
            recordsWritten.Add(float64(records))
            bytesWritten.Add(float64(bytes))
        },
        OnFlush: func(f batch.FlushInfo) {
            outcome := "success"
            if f.Err != nil {
                outcome = "error"
            }
            flushDuration.WithLabelValues(outcome).Observe(f.Duration.Seconds())
            if f.Attempt > 1 {
                flushRetries.Inc()
            }
        },
        OnDrop: func(records int, reason batch.DropReason) {
            recordsDropped.WithLabelValues(reason.String()).Add(float64(records))
        },
        OnDeadLetter: func(records int) {
            recordsDeadLettered.Add(float64(records))
        },
        OnBackpressure: func(s batch.State, d batch.Decision) {
            diskFull := "false"
            if s.DiskFull {
                diskFull = "true"
            }
            backpressure.WithLabelValues(d.String(), diskFull).Inc()
        },
        OnCheckpoint: func(lsn uint64) {
            checkpointLSN.Set(float64(lsn))
        },
    }
}

// pollStats fills the gauges. Stop it by cancelling ctx.
func pollStats(ctx context.Context, buf *batch.Buffer[Event], every time.Duration) {
    t := time.NewTicker(every)
    defer t.Stop()
    for {
        select {
        case <-ctx.Done():
            return
        case <-t.C:
            s := buf.Stats()
            pendingRecords.Set(float64(s.PendingRecords))
            pendingBytes.Set(float64(s.PendingBytes))
            oldestAge.Set(s.OldestAge.Seconds())
            sinkFailures.Set(float64(s.SinkFailures))
        }
    }
}
```

Wiring it up:

```go
buf, err := batch.Open[Event](dir, sink, codec, batch.WithObserver(observer()))
if err != nil {
    return err
}
go pollStats(ctx, buf, 10*time.Second)
```

## OpenTelemetry

The counters and histogram work the same way. Gauges are nicer here, because an observable
gauge can read `Stats()` on the SDK's own collection schedule — no polling goroutine:

```go
package myapp

import (
    "context"

    "go.opentelemetry.io/otel"
    "go.opentelemetry.io/otel/attribute"
    "go.opentelemetry.io/otel/metric"

    batch "github.com/elqsar/better-batch"
)

func instrument(ctx context.Context, buf *batch.Buffer[Event]) (batch.Observer, error) {
    m := otel.Meter("github.com/elqsar/better-batch")

    written, err := m.Int64Counter("batch.records.written",
        metric.WithDescription("Records accepted by the buffer."))
    if err != nil {
        return batch.Observer{}, err
    }
    flushDur, err := m.Float64Histogram("batch.flush.duration",
        metric.WithUnit("s"),
        metric.WithDescription("Duration of one sink flush attempt."))
    if err != nil {
        return batch.Observer{}, err
    }
    dropped, err := m.Int64Counter("batch.records.dropped")
    if err != nil {
        return batch.Observer{}, err
    }
    pressure, err := m.Int64Counter("batch.backpressure")
    if err != nil {
        return batch.Observer{}, err
    }

    // Gauges pull from Stats whenever the SDK collects.
    pendingRecords, err := m.Int64ObservableGauge("batch.pending.records")
    if err != nil {
        return batch.Observer{}, err
    }
    pendingBytes, err := m.Int64ObservableGauge("batch.pending.bytes")
    if err != nil {
        return batch.Observer{}, err
    }
    oldestAge, err := m.Float64ObservableGauge("batch.oldest.age", metric.WithUnit("s"))
    if err != nil {
        return batch.Observer{}, err
    }
    if _, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
        s := buf.Stats()
        o.ObserveInt64(pendingRecords, s.PendingRecords)
        o.ObserveInt64(pendingBytes, s.PendingBytes)
        o.ObserveFloat64(oldestAge, s.OldestAge.Seconds())
        return nil
    }, pendingRecords, pendingBytes, oldestAge); err != nil {
        return batch.Observer{}, err
    }

    return batch.Observer{
        OnWrite: func(records, bytes int) {
            written.Add(ctx, int64(records))
        },
        OnFlush: func(f batch.FlushInfo) {
            flushDur.Record(ctx, f.Duration.Seconds(), metric.WithAttributes(
                attribute.Bool("error", f.Err != nil),
                attribute.Int("attempt", f.Attempt),
            ))
        },
        OnDrop: func(records int, reason batch.DropReason) {
            dropped.Add(ctx, int64(records),
                metric.WithAttributes(attribute.String("reason", reason.String())))
        },
        OnBackpressure: func(s batch.State, d batch.Decision) {
            pressure.Add(ctx, 1, metric.WithAttributes(
                attribute.String("decision", d.String()),
                attribute.Bool("disk_full", s.DiskFull),
            ))
        },
    }, nil
}
```

Note the ordering: `RegisterCallback` needs the `*Buffer`, and `WithObserver` needs the
`Observer`. Open the buffer with the counters-only observer first and register the gauge
callback after, or keep a pointer the callback reads lazily.

## Minimal version

If you only want to know that data is being lost:

```go
batch.WithAsyncObserver(batch.Observer{
    OnDrop: func(records int, reason batch.DropReason) {
        slog.Warn("buffer dropped records", "count", records, "reason", reason)
    },
}, 1024)
```

`WithAsyncObserver` rather than `WithObserver` because `OnDrop` fires from inside the flusher's
read loop, and a `slog` handler writing to a slow or full destination blocks. Use `WithObserver`
here only if you know the handler never does.

## What to alert on

| Signal | Why |
| --- | --- |
| `OnDrop` rate > 0 | you are losing data, whatever the reason says |
| `Stats().OldestAge` climbing | the sink cannot keep up; the backlog is going stale |
| `Stats().SinkFailures` > 0 for minutes | the destination is down, not just slow |
| `OnFlush` with `Action == DeadLetterBatch` | the destination is rejecting your content, not failing to receive it |
| `OnBackpressure` with `disk_full=true` | the filesystem is the constraint now |
| `Stats().PendingBytes` near `WithCapacity` | the next burst starts shedding or blocking |
| `Stats().CheckpointErr` non-nil | checkpointing keeps failing, usually a full disk |
| `Stats().Err` non-nil | unrecoverable; records stay durable and replay on the next `Open` |

Once `Stats().Err` is set the buffer never drains again, so `Write` and `WriteBatch` reject
new records with an error matching `ErrFailed`, wrapping the cause. Records already written
stay durable and replay on the next `Open`.

`Stats().Err` and `CheckpointErr` are different in kind: `CheckpointErr` clears itself once a
checkpoint succeeds and the buffer keeps working meanwhile, while `Err` is terminal for that
`Buffer` instance.

---

## Configuration

| Option | Default | Notes |
| --- | --- | --- |
| `WithSync(mode, interval)` | `SyncPeriodic`, 5ms | durability vs. fsync cost |
| `WithFlush(records, bytes, interval)` | 1000, 4 MiB, 1s | batch-out triggers |
| `WithCapacity(records, bytes)` | 1e6, 1 GiB | cap on records the log still retains; 0 means unlimited |
| `WithOnFull(policy)` | `Block()` | what happens at capacity or on a full disk |
| `WithMaxInFlight(n)` | 1 | above 1 breaks ordering and the sink must be concurrent-safe |
| `WithRetry(backoff, maxAttempts)` | 100ms→30s, forever | 0 attempts means retry forever |
| `WithDeadLetter[T](sink)` | none | where exhausted batches go |
| `WithDeadLetterRetry(backoff, maxAttempts)` | primary ladder, 3 | retries for the dead-letter sink itself; 0 means forever |
| `WithOnDecodeFailure(f)` | drop and count | quarantine the raw bytes, or stop rather than lose the record |
| `WithCheckpointInterval(d)` | 200ms | longer means fewer fsyncs, more replay after a crash |
| `WithSegmentBytes(n)` | 64 MiB | soft cap; segments may overshoot by one commit batch |
| `WithMaxRecordBytes(n)` | 4 MiB | largest single encoded record; lowering it below stored records fails `Open` |
| `WithSalvage(f)` | off | cut interior corruption out on `Open` instead of failing; `f` reports each cut |
| `WithObserver(o)` | none | metrics hooks, run inline |
| `WithAsyncObserver(o, queue)` | none | metrics hooks that may block or re-enter |

## Codecs

`BytesCodec` and `StringCodec` store records verbatim; `JSONCodec[T]` is convenient rather
than fast. For a hot path, write your own:

```go
type Codec[T any] interface {
    Encode(dst []byte, v T) ([]byte, error) // append to dst, return the extended slice
    Decode(src []byte) (T, error)
}
```

`Encode` appends so it can avoid allocating per record. **`Decode` receives a slice that
aliases an internal read buffer and is only valid until the next record is read** — copy
anything you keep.

### When a record will not decode

Payloads are bytes the buffer itself wrote, and every record is checksummed, so a decode
failure in practice means **the codec has changed since the record was written** — a rollout
replaying a backlog the previous build produced.

By default such a record is dropped with `ReasonDecode` rather than wedging the pipeline
behind it. `WithOnDecodeFailure` hands you the raw bytes instead, and lets you choose:

```go
batch.WithOnDecodeFailure(func(f batch.DecodeFailure) batch.DecodeAction {
    os.WriteFile(filepath.Join(quarantineDir, fmt.Sprint(f.LSN)), f.Payload, 0o600)
    return batch.DropRecord // ...or batch.StopBuffer
})
```

`DropRecord` is the default behaviour, so quarantining costs nothing else. `StopBuffer` halts
delivery instead: the buffer fails, nothing at or after that LSN is acknowledged, and a
restart with a codec that understands the record delivers it and everything behind it. That
is the choice for a buffer whose records must not be lost to a bad deploy — but a stopped
buffer never drains, so `Write` then returns `ErrFailed` and the backlog stays on disk until
you fix the codec.

`f.Payload` aliases the read buffer and is only valid until the handler returns, and the
handler runs on the flusher's goroutine — copy what you keep, and do not block.

## Operational notes

- **Owner-only files.** The buffer creates its directory `0700` and its files `0600`: the
  log holds whatever you buffer, which is often user data. A directory that already exists
  keeps the mode it has, and so do files written by an older version.
- **One writer per directory**, enforced with a lock file. A second `Open` fails. The lock
  is `flock`, so enforcement is Unix-only; elsewhere the single-writer rule is yours to keep.
- **Sequence numbers are never reused.** They are claimed durably, a block at a time, before
  any record is handed one, so a crash that loses the log's tail resumes above the numbers
  that went with it rather than renumbering over them. The visible effect is a one-off gap
  in `Batch.ID` after an unclean restart — the price of a key the sink can trust. A clean
  `Close` gives the unused remainder of the block back, so an orderly restart continues
  where it left off.
- **Recovery** scans and checksum-verifies every segment on open. A bad record that
  reaches the end of the log is a torn tail — expected after a crash — and is truncated.
  A bad record with intact records after it is interior corruption and fails `Open`,
  because truncating there would silently discard durable records and the implicit LSN
  numbering cannot be reconstructed across a hole. A length field above the configured
  `WithMaxRecordBytes` is checksummed before anything is decided: if it verifies, the
  record is real and was written under a larger limit, and `Open` fails rather than
  deleting it. The one blind spot is a length field that is corrupt *and* fails its
  checksum when the remaining bytes in the final segment fit within one `WithMaxRecordBytes`
  record: the next record boundary is unrecoverable, so it is indistinguishable from a torn
  header and is truncated. Larger remaining tails fail `Open` with `ErrCorrupt` (or are
  salvaged under `WithSalvage`).
- **Salvaging a damaged log.** For a buffer that has to come back without an operator,
  `WithSalvage(f)` turns interior corruption into a bounded loss instead of a failed `Open`.
  The damaged segment is cut back to its last good record, and every segment after it is
  kept and delivered. The sequence numbers of the lost records become a gap and are never
  reused. The cut bytes are copied to a `<segment>.corrupt-<offset>-<time>` file beside it,
  which the buffer never reads or deletes. At most one segment's worth of records is lost
  (`WithSegmentBytes`). They are not counted in `Dropped`, because nothing can say how many
  there were. `f` receives a `Salvage` describing each cut, so alert on it.
- **Crash replay** starts from the last checkpoint, so `WithCheckpointInterval` sets how
  much gets re-delivered. Duplicates are the contract, not a bug. The checkpoint is fsynced
  while `SyncNever` records are not, so it can survive a machine crash that the log tail did
  not; `Open` clamps it back to the log's durable end. Nothing is lost — everything at or
  below the mark was already acked by the sink.
- **`Flush(ctx)`** waits until every record written before the call has been *resolved* —
  accepted by the sink, handed to the dead-letter sink, or dropped by policy, by a decode
  failure, or by running out of retries. It means "nothing written before this call is still
  pending", not "everything written before this call reached the sink": the low-water mark it
  waits on advances past records that were disposed of just as it does past delivered ones.
  Compare `Stats().Flushed`, `Dropped` and `DeadLettered` across the call to tell the
  outcomes apart.
- **`Close(ctx)`** drains, checkpoints, and releases the directory. If `ctx` expires it stops
  waiting and returns the error; nothing is lost, since unacknowledged records replay on the
  next `Open`. A delivery that fails because the shutdown cancelled it is not counted as a
  retry that ran out, so it is neither dead-lettered nor dropped. A sink that ignores its
  context can still stall shutdown.
- **Sizing:** `WithCapacity` bounds the backlog on disk, so it is the number that decides how
  long an outage you can ride out. At 1 KiB per event, 1 GiB is roughly a million events. It
  also bounds a single `WriteBatch`: one above either limit fails with `ErrTooLarge`, since an
  empty buffer could not admit it either. It
  counts every record the log still holds, whatever became of it: with `WithMaxInFlight`
  above 1 a batch that never completes pins the low-water mark, and everything behind it —
  records the sink has already taken, records dropped by policy, records that would not
  decode — stays on disk and keeps holding its capacity until that batch lands.

## Design notes

`DESIGN.md` covers the decisions, the storage format, the measurements, and the bugs found
along the way.
