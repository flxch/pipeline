# pipeline

Package `github.com/flxch/pipeline` assembles concurrent processing pipelines
in Go from **sources**, **stages**, and **sinks** that are connected by typed
streams.  It is built on goroutines and channels and uses generics, so stage
functions work with your own types and need no type assertions.

- Typed `Source -> Stage -> ... -> Sink` pipelines, including fan-out (`Tee`)
  and fan-in (`Merge`).
- Worker pools per stage, with optional order-preserving output.
- Graceful shutdown that drains in-flight items, and immediate abort via
  `context.Context`.
- Configurable error handling (skip failed items or fail fast), panic
  recovery, and per-stage counters.
- Wiring is validated at start: duplicate names, unconsumed streams, and
  streams consumed twice are reported as errors instead of deadlocking.

Requires Go 1.27 or later: the `Add...`, `Merge`, and `Tee` operations are
generic methods of `*Pipeline`, which the language supports since Go 1.27.

```
go get github.com/flxch/pipeline
```

## Example

The program below parses numbers from text, squares them on four workers (in
input order), keeps the odd squares, and sends each to a printer and a
summing sink.  Input that does not parse is reported and dropped.

```go
package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"

	"github.com/flxch/pipeline"
)

func main() {
	input := "3\n8\nfour\n15\n42\n-7\n23\n"

	// Cancelling ctx (Ctrl-C) aborts the pipeline.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Defaults for all stages; each stage can override them.
	p := pipeline.New(
		pipeline.WithBufferSize(8),
		pipeline.WithOnError(func(ev pipeline.ErrorEvent) {
			log.Printf("dropped item at %q: %v", ev.Stage, ev.Err)
		}),
	)

	// Source: split the input into lines and parse each line.  Lines that do
	// not parse are reported to the OnError hook and dropped.
	numbers := p.AddScanSource("parse", strings.NewReader(input), bufio.ScanLines,
		func(line []byte) (int, error) { return strconv.Atoi(string(line)) })

	// Stage: square the numbers on four workers.  WithOrdered keeps the
	// results in input order.
	squares := p.AddMap("square", numbers,
		func(_ context.Context, n int) (int, error) { return n * n, nil },
		pipeline.WithWorkers(4), pipeline.WithOrdered())

	// Stage: keep only the squares of odd numbers.
	odd := p.AddFilter("odd", squares, func(n int) bool { return n%2 == 1 })

	// Fan-out: send every item to both a printer and a counter.
	copies := p.Tee("tee", odd, 2)

	p.AddWriterSink("print", copies[0], os.Stdout,
		func(n int) ([]byte, error) { return []byte(fmt.Sprintln(n)), nil })

	sum := 0
	p.AddSink("sum", copies[1],
		func(_ context.Context, n int) error { sum += n; return nil })

	// Start launches all stages; the source ends at the end of the input, so
	// Wait returns when everything has drained.
	if err := p.Start(ctx); err != nil {
		log.Fatal(err)
	}
	if err := p.Wait(); err != nil {
		log.Fatal(err)
	}
	fmt.Println("sum:", sum)

	for _, s := range p.Stats() {
		fmt.Printf("%-7s in=%d out=%d errors=%d\n", s.Name, s.In, s.Out, s.Errors)
	}

}
```

Output (the log line goes to stderr and may appear in a different position):

```
2026/12/21 20:20:55 dropped item at "parse": strconv.Atoi: parsing "four": invalid syntax
9
225
49
529
sum: 812
parse   in=0 out=6 errors=1
square  in=6 out=6 errors=0
odd     in=6 out=4 errors=0
tee     in=4 out=4 errors=0
print   in=4 out=0 errors=0
sum     in=4 out=0 errors=0
```

## Concepts

### Building and starting

A pipeline is built in two phases.  The `Add...` functions wire up the stages
and return a `Stream`, which is the input of the next stage.  Nothing runs
until `Start(ctx)`, which validates the wiring and launches the goroutines.
`Wait()` blocks until the pipeline has finished.

| Function | Purpose |
|---|---|
| `p.AddSource(name, fn)` | Source from a function that calls `emit` for each item |
| `p.AddReaderSource(name, r, decode)` | Source that turns every `Read` of an `io.Reader` into one item |
| `p.AddScanSource(name, r, split, decode)` | Source that splits a reader into tokens (lines, words, ...) |
| `p.AddStage(name, in, fn)` | General stage: zero or more outputs per input |
| `p.AddProcess(name, in, fn)` | Stage that owns its whole input stream (a channel): batching, windows, joins, timers, wrapping algorithms |
| `p.AddMap(name, in, fn)` | One output per input |
| `p.AddFilter(name, in, keep)` | Forward only items for which `keep` is true |
| `p.Merge(name, []Stream[T]{a, b, ...}, opts...)` | Combine several streams into one |
| `p.Tee(name, in, n)` | Copy a stream to `n` consumers |
| `p.AddSink(name, in, fn)` | Consume items with a function |
| `p.AddWriterSink(name, in, w, encode)` | Encode items and write them to an `io.Writer` |

Stage names must be unique; they appear in logs, errors, and `Stats()`.

### Ending a pipeline

| Operation | Effect |
|---|---|
| End of input (all sources return, e.g. EOF) | **Drain**: everything in flight is processed, then `Wait` returns `nil` |
| `Stop()` | **Drain** on demand: sources stop, everything in flight is processed |
| `Shutdown(ctx)` | `Stop`, then wait; **abort** if `ctx` expires first |
| `Abort()`, cancelling the context given to `Start`, or a failure under `FailFast` | **Abort**: stages stop at once, items in flight are dropped |

The context passed to stage functions is cancelled on abort.  Source functions
see their context cancelled by `Stop` as well.  Functions that block should
respect their context; otherwise an abort waits for them.

```go
// A pipeline that never ends on its own: drain on a signal, but give up
// after five seconds.
<-sigCtx.Done()
shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
if err := p.Shutdown(shutdownCtx); err != nil {
	log.Print(err)
}
```

### Ticks and watermark merging

`WithTick(interval, fn)` makes a source or stage call `fn() (Out, bool)` every
interval and emit the item if `fn` returns `true` (`false` skips the tick).
`WithIdleTick` does the same only when no item has arrived for the interval.
Typical uses are heartbeat or watermark messages that let downstream windows
close while the input is quiet, keep-alive messages, and periodic summaries.
For sinks, `WithSinkTick(interval, fn func() error)` and `WithSinkIdleTick`
call `fn`, for example to flush a writer.  A stage calls `fn` in the goroutine
that processes its items; a source has a separate ticker goroutine.  A tick is
per stage (not a pipeline default), needs a single worker, and stops when the
input is closed, on abort and, for sources, on `Stop`.  `Start` reports a tick
function whose type does not match the stage (`ErrOptionType`).

`WithMergeMin(mark, build, compare)` makes `Merge` replace the watermarks of its
inputs by their minimum: ordinary items pass at once, and a watermark is sent
when the minimum of the latest watermarks of the open inputs advances.  Merged
items are interleaved, so restore the order in a following stage if it matters.

### Process stages

`AddStage` calls its function once per item, so it cannot keep an end-of-stream
hook or wrap an algorithm that wants the whole stream.  `AddProcess` calls its
function once with the input channel and an `emit` function.  After the input
has ended, the function can still emit (to flush buffered state).  `Seq` turns
the channel into an iterator for the common case of a plain loop:

```go
batches := p.AddProcess("batch", items,
	func(ctx context.Context, in <-chan int, emit func([]int) error) error {
		var cur []int
		for v := range pipeline.Seq(ctx, in) {
			if cur = append(cur, v); len(cur) == 3 {
				if err := emit(cur); err != nil {
					return err
				}
				cur = nil
			}
		}
		if len(cur) > 0 {
			return emit(cur) // flush at the end of the stream
		}
		return nil
	})
```

Because the function owns the channel, it can wait for the input together with
a timer in one `select` (for example, to flush a partial batch when the input is
idle).  Such a function must also wait for `ctx.Done()`, detect that the channel
is closed, and read the channel from one goroutine only; the documentation of
`ProcessFunc` has the details and a fast-path pattern.  The pipeline cannot
count items read from the raw channel, so `Stats` counts only the outputs of a
process stage.

Input that the function leaves unread is discarded after it returns, so
upstream stages never block on a finished process.  An error or panic ends the
stage and `Wait` returns it.  The `github.com/flxch/sliding/stage` package builds
windowed aggregation on this.

### Errors

An error returned by a stage function, or a panic (recovered and reported as a
`*PanicError`), fails only the current item.

- `SkipItem` (default): log, count, call the `WithOnError` hook, drop the item.
- `FailFast`: abort the pipeline; `Wait` returns the error wrapped in a
  `*StageError` that names the stage (`errors.Is` and `errors.As` work).

An error returned by a source ends that source; the rest of the pipeline
drains and `Wait` returns the error.  `Start` returns `ErrDuplicateName`,
`ErrUnconsumed`, or `ErrStreamReused` (joined, if several apply) for wiring
mistakes.

### Options

Options are passed to `New` to set defaults for all stages, and to an `Add`
function to override them for one stage.

| Option | Meaning | Default |
|---|---|---|
| `WithLogger(l)` | `*slog.Logger`; records carry a `stage` attribute | discard |
| `WithBufferSize(n)` | Capacity of a stage's output channel | 16 |
| `WithWorkers(n)` | Goroutines processing items of a stage | 1 |
| `WithOrdered()` | With several workers, emit results in input order | off |
| `WithErrorPolicy(p)` | `SkipItem` or `FailFast` | `SkipItem` |
| `WithOnError(fn)` | Hook called for every failed item | none |
| `WithIdleWait(d)` | Wait after a read returned neither data nor error | 5ms |
| `WithReadSize(n)` | Read buffer size of `AddReaderSource` | 4096 |

### Readers

An `io.Reader` is a byte stream without message boundaries.  `AddReaderSource`
turns every `Read` into one item, which only makes sense for readers that
deliver whole messages per `Read` (or with `WithReadSize(1)`).  Use
`AddScanSource` for text.  `decode` receives a private copy of the bytes and
may keep it.

Reads happen in a helper goroutine, so a blocked `Read` does not delay `Stop`,
`Abort`, or `Shutdown`.  The helper exits when the `Read` returns; close the
reader to release it.  The pipeline never closes your readers or writers.

### Parallel stages

`WithWorkers(n)` processes items on `n` goroutines.  Without `WithOrdered`, the
output order is undefined.  With it, results are emitted in input order, but a
slow item delays the items behind it.  Writer sinks are always sequential.

## Testing

```
go test -race ./...
```

Run tests with the race detector; a stage function that shares state between
workers must synchronize it.
