package pipeline

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// The errors that Start, Wait and Stats report.  Wiring errors are returned by
// Start (joined), the others by Wait or by the Add functions.
var (
	ErrStarted       = errors.New("pipeline: already started")
	ErrNotStarted    = errors.New("pipeline: not started")
	ErrAborted       = errors.New("pipeline: aborted")
	ErrDuplicateName = errors.New("pipeline: duplicate stage name")
	ErrUnconsumed    = errors.New("pipeline: stream is never consumed")
	ErrStreamReused  = errors.New("pipeline: stream is consumed more than once")
	ErrInvalidStream = errors.New("pipeline: invalid (zero) stream")
	ErrOptionType    = errors.New("pipeline: option does not match the type of the stage")

	errStopped  = errors.New("pipeline: stopped")
	errNoOutput = errors.New("pipeline: stage has no output")
)

// StageError wraps an error with the name of the stage it occurred in.
type StageError struct {
	Stage string
	Err   error
}

// Error implements error.
func (e *StageError) Error() string { return fmt.Sprintf("pipeline: stage %q: %v", e.Stage, e.Err) }

// Unwrap returns the wrapped error, so that errors.Is and errors.As work.
func (e *StageError) Unwrap() error { return e.Err }

// PanicError is the error reported when a user function panics.
type PanicError struct {
	Value any
	Stack []byte
}

// Error implements error.  The stack is available as the field Stack.
func (e *PanicError) Error() string { return fmt.Sprintf("panic: %v", e.Value) }

// StageStats is a snapshot of a stage's counters.
type StageStats struct {
	Name   string
	In     uint64 // items received (not set for sources)
	Out    uint64 // items emitted (not set for sinks)
	Errors uint64 // items that failed
}

// stage holds the name and the counters of a stage.  The counters are atomic
// because workers of one stage update them concurrently and Stats reads them.
type stage struct {
	name string
	in   atomic.Uint64
	out  atomic.Uint64
	errs atomic.Uint64
}

// A Stream connects the output of one stage to the input of the next.  A
// stream must be consumed by exactly one stage.
type Stream[T any] struct {
	ch   chan T
	node *node
}

// node represents the output of a stage in the wiring graph.  Start uses it to
// find streams that nobody consumes, and consume to find streams that are
// consumed twice.
type node struct {
	name     string
	consumed bool
}

// A Pipeline is a set of connected stages.  Create it with New.  A pipeline
// can be started once.
type Pipeline struct {
	cfg config

	mu        sync.Mutex
	started   bool
	buildErrs []error
	names     map[string]struct{}
	nodes     []*node
	stages    []*stage
	runners   []func()

	// Set by Start.
	ctx       context.Context // cancelled on abort
	cancel    context.CancelCauseFunc
	srcCtx    context.Context // additionally cancelled by Stop
	srcCancel context.CancelCauseFunc
	wg        sync.WaitGroup
	done      chan struct{}

	errMu    sync.Mutex
	firstErr error
}

// New creates a pipeline.  The options are the defaults for all stages and can
// be overridden per stage.
func New(opts ...Option) *Pipeline {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}
	cfg.normalize()
	p := &Pipeline{
		cfg:   cfg,
		names: make(map[string]struct{}),
		done:  make(chan struct{}),
	}
	if cfg.tick != nil {
		// A tick is specific to the output type of a stage, so it cannot be a default.
		p.buildErrs = append(p.buildErrs, fmt.Errorf("pipeline: a tick option is per stage and cannot be a pipeline default: %w", ErrOptionType))
		p.cfg.tick = nil
	}
	return p
}

// stageConfig returns the settings of a stage: the pipeline defaults with the
// stage's options applied.
func (p *Pipeline) stageConfig(opts []Option) config {
	cfg := p.cfg
	for _, o := range opts {
		o(&cfg)
	}
	cfg.normalize()
	return cfg
}

// newStage registers a stage name.  Wiring mistakes are collected and reported
// by Start; adding to a started pipeline is a programming error and panics.
func (p *Pipeline) newStage(name string) *stage {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		panic(ErrStarted)
	}
	if _, dup := p.names[name]; dup {
		p.buildErrs = append(p.buildErrs, fmt.Errorf("%w: %q", ErrDuplicateName, name))
	}
	p.names[name] = struct{}{}
	st := &stage{name: name}
	p.stages = append(p.stages, st)
	return st
}

// AddBuildError records an error found while building the pipeline.  Start
// returns it, joined with the other build errors.  Packages that add their own
// stages on top of the pipeline use it to report an invalid configuration at
// Start instead of failing at run time.  It panics if the pipeline has started.
func (p *Pipeline) AddBuildError(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		panic(ErrStarted)
	}
	p.buildErrs = append(p.buildErrs, err)
}

// register adds the function that runs a stage.  Start launches all registered
// functions, each in its own goroutine.
func (p *Pipeline) register(run func()) {
	p.mu.Lock()
	p.runners = append(p.runners, run)
	p.mu.Unlock()
}

// newStream creates the output channel of a stage and the Stream that wraps it
// and records it in the wiring graph.  size is the channel's capacity.
func newStream[T any](p *Pipeline, name string, size int) (chan T, Stream[T]) {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := &node{name: name}
	p.nodes = append(p.nodes, n)
	ch := make(chan T, size)
	return ch, Stream[T]{ch: ch, node: n}
}

// consume marks the stream s as consumed by the stage named by and returns its
// channel.  A zero stream or a stream that is consumed twice is a build error,
// which Start reports; the returned channel is then unusable but harmless, since
// nothing runs in that case.
func consume[T any](p *Pipeline, s Stream[T], by string) <-chan T {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case s.node == nil:
		p.buildErrs = append(p.buildErrs, fmt.Errorf("%w: input of %q", ErrInvalidStream, by))
	case s.node.consumed:
		p.buildErrs = append(p.buildErrs, fmt.Errorf("%w: output of %q (again by %q)", ErrStreamReused, s.node.name, by))
	default:
		s.node.consumed = true
	}
	return s.ch
}

// Start validates the wiring and starts all stages.  It fails with a joined
// error (see ErrDuplicateName, ErrUnconsumed, ErrStreamReused) if the wiring
// is wrong, in which case no goroutine is started.  Cancelling ctx aborts the
// pipeline.
func (p *Pipeline) Start(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return ErrStarted
	}
	errs := append([]error(nil), p.buildErrs...)
	for _, n := range p.nodes {
		if !n.consumed {
			errs = append(errs, fmt.Errorf("%w: output of %q", ErrUnconsumed, n.name))
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	p.started = true
	p.ctx, p.cancel = context.WithCancelCause(ctx)
	p.srcCtx, p.srcCancel = context.WithCancelCause(p.ctx)
	for _, run := range p.runners {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			run()
		}()
	}
	go func() {
		p.wg.Wait()
		if p.ctx.Err() != nil { // parent cancelled (an abort has recorded its error already)
			p.record(context.Cause(p.ctx))
		}
		p.cancel(nil) // release context resources
		close(p.done)
	}()
	return nil
}

// isStarted reports whether Start has succeeded.
func (p *Pipeline) isStarted() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.started
}

// Wait blocks until all stages have terminated and returns the first error
// that ended or marked the run: a source failure, an item error under
// FailFast, ErrAborted, or the cause of the cancellation of Start's context.
// It returns nil after a normal drain or Stop.  Item errors under SkipItem are
// not returned; see Stats and WithOnError.
func (p *Pipeline) Wait() error {
	if !p.isStarted() {
		return ErrNotStarted
	}
	<-p.done
	p.errMu.Lock()
	defer p.errMu.Unlock()
	return p.firstErr
}

// Done returns a channel that is closed when the pipeline has terminated.
func (p *Pipeline) Done() <-chan struct{} { return p.done }

// Stop gracefully stops the pipeline: sources stop producing, and everything
// already in the pipeline is processed.  Stop returns immediately; use Wait
// to wait for the drain.  It is safe to call more than once, and has no effect
// on a pipeline that has not been started.
func (p *Pipeline) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		p.srcCancel(errStopped)
	}
}

// Abort stops the pipeline immediately, dropping items in flight.  Wait
// returns ErrAborted unless the pipeline failed earlier.
func (p *Pipeline) Abort() { p.abort(ErrAborted) }

// abort cancels the pipeline with the cause err unless it has finished already.
func (p *Pipeline) abort(err error) {
	if !p.isStarted() {
		return
	}
	select {
	case <-p.done:
	default:
		p.fail(err)
	}
}

// Shutdown stops the pipeline gracefully like Stop and waits for it to
// finish.  If ctx expires first, the pipeline is aborted.  It returns the same
// as Wait, or ErrNotStarted.
func (p *Pipeline) Shutdown(ctx context.Context) error {
	if !p.isStarted() {
		return ErrNotStarted
	}
	p.Stop()
	select {
	case <-p.done:
	case <-ctx.Done():
		p.abort(context.Cause(ctx))
		<-p.done
	}
	return p.Wait()
}

// Stats returns a snapshot of the counters of all stages in the order they
// were added.
func (p *Pipeline) Stats() []StageStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	res := make([]StageStats, len(p.stages))
	for i, st := range p.stages {
		res[i] = StageStats{Name: st.name, In: st.in.Load(), Out: st.out.Load(), Errors: st.errs.Load()}
	}
	return res
}

// record remembers the first error.
func (p *Pipeline) record(err error) {
	p.errMu.Lock()
	if p.firstErr == nil {
		p.firstErr = err
	}
	p.errMu.Unlock()
}

// fail records the error and aborts the pipeline.
func (p *Pipeline) fail(err error) {
	p.record(err)
	p.cancel(err)
}

// itemError handles a failed item (or a failed source) of a stage.
func (p *Pipeline) itemError(st *stage, cfg *config, item any, err error) {
	st.errs.Add(1)
	cfg.logger.Error("item failed", "stage", st.name, "error", err)
	if cfg.onError != nil {
		cfg.onError(ErrorEvent{Stage: st.name, Item: item, Err: err})
	}
	if cfg.policy == FailFast {
		p.fail(&StageError{Stage: st.name, Err: err})
	}
}

// stageDone evaluates the result of a source or process function, which ends
// its stage when it returns.
func (p *Pipeline) stageDone(st *stage, cfg *config, err error) {
	if err == nil || p.ctx.Err() != nil {
		return // finished, or the pipeline is aborting anyway
	}
	if p.srcCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, errStopped)) {
		return // graceful stop
	}
	p.itemError(st, cfg, nil, err)
	p.record(&StageError{Stage: st.name, Err: err}) // a failed stage always ends the run with an error
}

// safely calls fn and converts a panic to a *PanicError.
func safely(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Value: r, Stack: debug.Stack()}
		}
	}()
	return fn()
}

// send sends v unless ctx is cancelled first.
func send[T any](ctx context.Context, out chan<- T, v T) error {
	select {
	case out <- v:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
