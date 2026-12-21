// NOTE: Some functions cannot be methods of Pipeline because older versions of
// Go do not support generic methods (generic methods were introduced in Go
// 1.27).  This is the last version of the package that compiles with Go
// versions prior to Go 1.27.  There are no plans to support it further.  The
// new API of the pipeline package requires Go 1.27.

// Package pipeline assembles concurrent processing pipelines from sources,
// stages, and sinks that are connected by typed streams.
//
// # Building a pipeline
//
// A pipeline is built in two phases.  In the build phase, the Add functions
// wire up the stages; nothing runs yet:
//
//   - [AddSource], [AddReaderSource], and [AddScanSource] produce items.
//   - [AddStage] transforms items; [AddMap] and [AddFilter] are shortcuts for
//     the common cases.
//   - [Merge] combines several streams into one, and [Tee] copies a stream to
//     several consumers.
//   - [AddSink] and [AddWriterSink] consume items.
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
// [AddReaderSource] turns every Read into one item, which is only meaningful
// for readers that deliver whole messages per Read (or with a read size of
// one).  Use [AddScanSource] to split text into lines or other tokens.
//
// Reads happen in a helper goroutine, so a blocked Read does not delay Stop,
// Abort, or Shutdown.  The helper exits when the Read returns; closing the
// reader releases it.  The pipeline does not close readers or writers.
//
// # Monitoring
//
// [Pipeline.Stats] returns per-stage counters of received items, emitted
// items, and errors.
package pipeline
