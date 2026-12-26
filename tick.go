package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// tickSpec is a tick option.  fn is a func() (Out, bool) for sources and stages
// and a func() error for sinks; it is stored untyped and checked when the stage
// is added.
type tickSpec struct {
	interval time.Duration
	idle     bool
	sink     bool
	fn       any
}

// WithTick makes a source or a stage call fn every interval and, if fn returns
// true, emit the returned item to its output, as if the stage had produced it.
// It is meant for heartbeat messages: a watermark that lets downstream windows
// close although no data arrives, a keep-alive message, or a periodic summary.
// If fn returns false, this tick is skipped: nothing is sent, and the returned
// item is ignored.  Return false when there is nothing correct to say, for
// example before the first watermark is known, or when a heartbeat would not be
// newer than the last one.
//
// Ticks are periodic: they fire every interval regardless of the load.  For
// ticks that fire only when the stage is idle, see [WithIdleTick].
//
// A stage calls fn in the goroutine that processes its items, never at the same
// time as the stage function, so fn and the stage function can share state
// without locks.  A source has a separate ticker goroutine, so for a source fn
// runs concurrently with the source function and must synchronize shared
// state.  The tick stops when the stage's input is closed, when the pipeline
// is aborted and, for a source, when Stop is called or the source function
// returns.  fn should not block for long.  A panic or an error of emit is
// handled like an item error.
//
// The tick option is per stage and not a pipeline default.  It is refused (Start
// returns an error) for a stage with several workers, because a tick could
// overtake items that are still in flight, for sinks (use [WithSinkTick]), and
// for stages that do not call a user function per item (AddProcess, Merge,
// Tee).  The type Out must be the output type of the stage; otherwise Start
// returns an error that wraps [ErrOptionType].
func WithTick[Out any](interval time.Duration, fn func() (Out, bool)) Option {
	return func(c *config) { c.tick = &tickSpec{interval: interval, fn: fn} }
}

// WithIdleTick is like [WithTick], but fn is called only when the stage is
// idle: when interval has passed without an input item (for a source: without
// an emitted item).  Under constant load it never fires.  After a tick, the
// stage waits for another interval.
func WithIdleTick[Out any](interval time.Duration, fn func() (Out, bool)) Option {
	return func(c *config) { c.tick = &tickSpec{interval: interval, idle: true, fn: fn} }
}

// WithSinkTick makes a sink call fn every interval, for example to flush a
// buffered writer, to close an idle connection, or to write a checkpoint.  fn
// runs in the goroutine that processes the items, never at the same time as the
// sink function.  An error of fn is handled like an item error.  It is refused
// for a sink with several workers.
func WithSinkTick(interval time.Duration, fn func() error) Option {
	return func(c *config) { c.tick = &tickSpec{interval: interval, sink: true, fn: fn} }
}

// WithSinkIdleTick is like [WithSinkTick], but fn is called only when no input
// item has arrived for interval.
func WithSinkIdleTick(interval time.Duration, fn func() error) Option {
	return func(c *config) { c.tick = &tickSpec{interval: interval, idle: true, sink: true, fn: fn} }
}

// resolveTick checks the tick option of a stage and returns the function that
// performs a tick, or nil if the stage has no tick.  A wrong option is reported
// as a build error.  For a sink, Out is struct{}.
func resolveTick[Out any](p *Pipeline, name string, cfg *config, sink bool) func(emit func(Out) error) error {
	ts := cfg.tick
	if ts == nil {
		return nil
	}
	bad := func(err error) func(func(Out) error) error {
		p.AddBuildError(fmt.Errorf("pipeline: stage %q: %w", name, err))
		return nil
	}
	switch {
	case ts.interval <= 0:
		return bad(errors.New("tick interval must be positive"))
	case cfg.workers > 1:
		return bad(errors.New("a tick needs a single worker (WithWorkers(1)), because it could overtake items in flight"))
	case ts.sink != sink:
		if sink {
			return bad(fmt.Errorf("%w: use WithSinkTick or WithSinkIdleTick for a sink", ErrOptionType))
		}
		return bad(fmt.Errorf("%w: WithSinkTick is for sinks", ErrOptionType))
	}
	if sink {
		fn, ok := ts.fn.(func() error)
		if !ok {
			return bad(fmt.Errorf("%w: sink tick function is %T", ErrOptionType, ts.fn))
		}
		return func(func(Out) error) error { return fn() }
	}
	fn, ok := ts.fn.(func() (Out, bool))
	if !ok {
		var want func() (Out, bool)
		return bad(fmt.Errorf("%w: tick function is %T, want %T", ErrOptionType, ts.fn, want))
	}
	return func(emit func(Out) error) error {
		if v, ok := fn(); ok {
			return emit(v)
		}
		return nil
	}
}

// rejectTick reports a build error if a stage that cannot tick has a tick option.
func rejectTick(p *Pipeline, name string, cfg *config, what string) {
	if cfg.tick != nil {
		p.AddBuildError(fmt.Errorf("pipeline: stage %q: a tick option is not supported by %s", name, what))
	}
}

// sourceTick runs the ticker goroutine of a source.  It returns the emit
// function that the source function must use and a stop function that ends the
// goroutine and waits for it, which must happen before the output is closed.
func sourceTick[T any](p *Pipeline, st *stage, cfg *config, tick func(emit func(T) error) error, emit func(T) error) (func(T) error, func()) {
	ts := cfg.tick
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	wrapped := emit
	if ts.idle {
		wrapped = func(v T) error {
			err := emit(v)
			last.Store(time.Now().UnixNano())
			return err
		}
	}
	ctx, cancel := context.WithCancel(p.srcCtx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTimer(ts.interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
			case <-ctx.Done():
				return
			}
			wait := ts.interval
			if ts.idle {
				if idle := time.Since(time.Unix(0, last.Load())); idle < ts.interval {
					t.Reset(ts.interval - idle) // not idle for long enough yet
					continue
				}
			}
			if err := safely(func() error { return tick(emit) }); err != nil {
				if p.ctx.Err() != nil {
					return
				}
				p.itemError(st, cfg, nil, err)
			}
			if ts.idle {
				last.Store(time.Now().UnixNano())
			}
			t.Reset(wait)
		}
	}()
	return wrapped, func() { cancel(); wg.Wait() }
}
