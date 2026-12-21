// Package pipeline assembles concurrent processing pipelines from sources,
// stages, and sinks that are connected by typed streams (channels).
//
// A pipeline is built in two phases.  In the build phase, AddSource, AddStage
// (and helpers such as AddMap and AddFilter), Merge, Tee, and AddSink wire up
// the stages; nothing runs yet.  Start validates the wiring and launches all
// goroutines.  Wait blocks until the pipeline has finished.
//
// A pipeline ends in one of three ways:
//
//   - Drain: all sources finish (for example, a reader reaches EOF) or
//     Stop is called.  Sources stop producing, the end of the data
//     propagates downstream by closing channels, and every item already in
//     the pipeline is processed.  No data is lost.
//   - Abort: the context passed to Start is cancelled, Abort is called, or
//     (with FailFast) an item fails.  All stages stop as soon as possible and
//     items in flight are dropped.
//   - Shutdown combines both: it drains, but aborts if a deadline expires.
//
// The context passed to stage functions is cancelled on abort only, so a
// function that respects it never delays an abort.  Sources additionally see
// their context cancelled by Stop.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

var (
	ErrStarted       = errors.New("pipeline: already started")
	ErrNotStarted    = errors.New("pipeline: not started")
	ErrAborted       = errors.New("pipeline: aborted")
	ErrDuplicateName = errors.New("pipeline: duplicate stage name")
	ErrUnconsumed    = errors.New("pipeline: stream is never consumed")
	ErrStreamReused  = errors.New("pipeline: stream is consumed more than once")
	ErrInvalidStream = errors.New("pipeline: invalid (zero) stream")

	errStopped  = errors.New("pipeline: stopped")
	errNoOutput = errors.New("pipeline: stage has no output")
)

// StageError wraps an error with the name of the stage it occurred in.
type StageError struct {
	Stage string
	Err   error
}

func (e *StageError) Error() string { return fmt.Sprintf("pipeline: stage %q: %v", e.Stage, e.Err) }
func (e *StageError) Unwrap() error { return e.Err }

// PanicError is the error reported when a user function panics.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string { return fmt.Sprintf("panic: %v", e.Value) }

// StageStats is a snapshot of a stage's counters.
type StageStats struct {
	Name   string
	In     uint64 // items received (not set for sources)
	Out    uint64 // items emitted (not set for sinks)
	Errors uint64 // items that failed
}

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
	return &Pipeline{
		cfg:   cfg,
		names: make(map[string]struct{}),
		done:  make(chan struct{}),
	}
}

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

func (p *Pipeline) register(run func()) {
	p.mu.Lock()
	p.runners = append(p.runners, run)
	p.mu.Unlock()
}

func newStream[T any](p *Pipeline, name string, size int) (chan T, Stream[T]) {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := &node{name: name}
	p.nodes = append(p.nodes, n)
	ch := make(chan T, size)
	return ch, Stream[T]{ch: ch, node: n}
}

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

// sourceDone evaluates the result of a source function.
func (p *Pipeline) sourceDone(st *stage, cfg *config, err error) {
	if err == nil || p.ctx.Err() != nil {
		return // finished, or the pipeline is aborting anyway
	}
	if p.srcCtx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, errStopped)) {
		return // graceful stop
	}
	p.itemError(st, cfg, nil, err)
	p.record(&StageError{Stage: st.name, Err: err}) // a failed source always ends the run with an error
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
