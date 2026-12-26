// Package pipeline assembles concurrent processing pipelines from sources,
// stages, and sinks that are connected by typed streams.
//
// # Building a pipeline
//
// A pipeline is built in two phases.  In the build phase, the Add functions
// wire up the stages; nothing runs yet:
//
//   - [Pipeline.AddSource], [Pipeline.AddReaderSource], and [Pipeline.AddScanSource] produce items.
//   - [Pipeline.AddStage] transforms items; [Pipeline.AddMap] and [Pipeline.AddFilter] are shortcuts for
//     the common cases.
//   - [Pipeline.AddProcess] adds a stage that owns its whole input stream, for
//     state that does not fit item-by-item processing (batching, windowing,
//     joins) and for wrapping algorithms that work on channels.
//   - [Pipeline.Merge] combines several streams into one, and [Pipeline.Tee] copies a stream to
//     several consumers.
//   - [Pipeline.AddSink] and [Pipeline.AddWriterSink] consume items.
//
// Sources, stages and sinks can have a tick: [WithTick] and [WithIdleTick] make a
// source or stage emit an item periodically or when idle (for example a
// heartbeat or watermark), and [WithSinkTick] and [WithSinkIdleTick] call a
// function on a sink (for example to flush).  [WithMergeMin] makes [Pipeline.Merge]
// forward watermarks as the minimum over its inputs.  Options whose types depend
// on the stage are checked by Start and report [ErrOptionType] on a mismatch.
//
// Each Add function returns a [Stream], which is passed as input to the next
// stage.  Every stream must be consumed by exactly one stage.
//
// [Pipeline.Start] then validates the wiring and launches all goroutines.  It
// reports duplicate stage names, streams that nobody consumes (which would
// deadlock the pipeline), and streams that are consumed more than once.
// Adding a stage to a started pipeline is a programming error and panics.
//
// # Ending a pipeline
//
// A pipeline ends in one of two ways.
//
// Draining stops the intake and processes everything that is already in the
// pipeline, so no data is lost.  It happens when all sources finish (for
// example, a reader reaches EOF), or when [Pipeline.Stop] is called.  Sources
// stop producing, and the end of the data propagates downstream by closing the
// channels between the stages.
//
// Aborting stops all stages as soon as possible and drops the items in flight.
// It happens when the context passed to [Pipeline.Start] is cancelled, when
// [Pipeline.Abort] is called, when an item fails under [FailFast], or when a
// deadline passed to [Pipeline.Shutdown] expires.
//
// [Pipeline.Wait] blocks until the pipeline has terminated.  [Pipeline.Shutdown]
// combines both ways: it drains, but aborts when its context expires.
//
// The context passed to stage functions is cancelled on abort only.  Source
// functions also see it cancelled by Stop, so a source that loops forever must
// watch it.  Functions that block (network calls, long computations) should
// respect their context; otherwise an abort waits for them.
//
// # Errors
//
// An error returned by a stage function (or a panic, which is recovered and
// reported as a [PanicError]) fails only the current item.  What happens next
// is set by the [ErrorPolicy]: [SkipItem] (the default) logs the error, counts
// it, and continues; [FailFast] aborts the pipeline, and [Pipeline.Wait]
// returns the error wrapped in a [StageError].  [WithOnError] installs a hook
// that sees every failed item under either policy.
//
// An error returned by a source ends that source.  The rest of the pipeline
// drains, and Wait returns the error.
//
// # Options
//
// Options are set for the whole pipeline in [New] and can be overridden for
// each stage in the Add functions: [WithLogger], [WithBufferSize],
// [WithWorkers], [WithOrdered], [WithErrorPolicy], [WithOnError],
// [WithIdleWait], and [WithReadSize].  Options that do not apply to a kind of
// stage are ignored.
//
// # Parallel stages
//
// [WithWorkers] runs a stage on several goroutines.  Output order is then
// undefined unless [WithOrdered] is also given, which emits the results in the
// order of the inputs at the price of head-of-line blocking: one slow item
// delays the items behind it.
//
// # Readers
//
// An [io.Reader] is a byte stream without message boundaries.
// [Pipeline.AddReaderSource] turns every Read into one item, which is only meaningful
// for readers that deliver whole messages per Read (or with a read size of
// one).  Use [Pipeline.AddScanSource] to split text into lines or other tokens.
//
// Reads happen in a helper goroutine, so a blocked Read does not delay Stop,
// Abort, or Shutdown.  The helper exits when the Read returns; closing the
// reader releases it.  The pipeline does not close readers or writers.
//
// # Monitoring
//
// [Pipeline.Stats] returns per-stage counters of received items, emitted
// items, and errors.
//
// # To do
//
//   - The code was tested on a Go 1.24 tree that was derived mechanically from
//     the Go 1.27 sources (methods rewritten to functions).  Compile and test
//     with Go 1.27, including gofmt of the files with generic methods.
//   - WithOrderCheck (a strict order check on a key, with the policies drop,
//     ignore, log and fail) is planned but not implemented.
//   - The loops of plain stages, sinks, Merge and Tee select on the input and
//     the context for every item.  Trying a non-blocking receive first, as the
//     tick loop and the stage package do, looked faster in a benchmark; apply
//     it to all runners after benchmarking.
//   - The idle tick resets a timer for every item (about 60 to 70 ns).  Checking
//     an activity counter when the timer fires would be cheaper, at the price of
//     an idle detection that is off by up to one interval.  The idle tick also
//     ignores output activity.
//   - A source tick runs in its own goroutine for all kinds of sources, so a
//     mark can race with the source's own items.  For reader and scan sources
//     the pump goroutine could emit the tick instead.
//   - Merge with WithMergeMin has no timeout for an input that stays silent;
//     give such an input a tick.  Ticks are refused for Merge, Tee and AddProcess.
//   - Stats counts only the outputs of AddProcess stages.
//   - Replace the real timers in the tick tests by testing/synctest.
//   - Items are not ordered by the pipeline.  A reorder stage that holds items
//     back until a watermark has passed them is future work; its home (this
//     package, sliding/stage or a new package) is open.
package pipeline
