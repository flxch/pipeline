package pipeline

import (
	"context"
	"iter"
)

// A ProcessFunc is the body of a process stage.  It is called once and
// receives the whole input stream as a channel, which is closed when the
// upstream stage has finished.  The function emits output items by calling
// emit, which blocks until the item is accepted and returns an error if the
// pipeline is aborted; the function should then return that error.  When the
// input channel is closed, the function can still emit (for example, to flush
// buffered state) before it returns.
//
// Because the function owns the channel, it can wait for the input together
// with other events, for example a timer, in one select.  The function must
//
//   - also wait for ctx.Done() and return when it fires (upstream stages close
//     their outputs after an abort, but not necessarily promptly),
//   - detect that the channel is closed (v, ok := <-in),
//   - read the channel from one goroutine only, and
//   - not use emit after it returns.
//
// A loop that only needs the items can use [Seq], which handles the first two
// points.  A stage that wants the cheapest receive path can try a non-blocking
// receive first and block in a select only when the channel is empty:
//
//	for {
//		select {
//		case v, ok := <-in: // fast path
//			if !ok { return flush() }
//			handle(v)
//			continue
//		default:
//		}
//		select {
//		case v, ok := <-in:
//			if !ok { return flush() }
//			handle(v)
//		case <-ticker.C:
//			tick()
//		case <-ctx.Done():
//			return ctx.Err()
//		}
//	}
//
// Input items the function does not consume are discarded after it returns,
// so that upstream stages never block on a finished process.
//
// An error returned by the function (or a panic) ends the stage: the rest of
// the input is discarded, the output is closed, and Wait returns the error.
//
// The pipeline cannot count items that the function receives from the raw
// channel, so [Pipeline.Stats] counts only the outputs of a process stage.
type ProcessFunc[In, Out any] func(ctx context.Context, in <-chan In, emit func(Out) error) error

// Seq returns the items of the channel in as an iterator.  The iteration ends
// when the channel is closed, when ctx is done, or when the loop body stops
// it.  It is a convenience for process functions that just loop over their
// input; the function must still not read from in elsewhere at the same time.
func Seq[T any](ctx context.Context, in <-chan T) iter.Seq[T] {
	return func(yield func(T) bool) {
		for {
			select {
			case v, ok := <-in:
				if !ok || !yield(v) {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}
}

// AddProcess adds a stage that owns its whole input stream.  Use it for state
// that does not fit the item-by-item model of AddStage: batching, windowing,
// deduplication, joins, stages that wait for timers, or wrapping an algorithm.
// fn runs in its own goroutine; the stage ends when fn returns, which closes
// the returned stream.
func (p *Pipeline) AddProcess[In, Out any](name string, in Stream[In], fn ProcessFunc[In, Out], opts ...Option) Stream[Out] {
	cfg := p.stageConfig(opts)
	rejectTick(p, name, &cfg, "AddProcess (select on a timer in the process function instead)")
	st := p.newStage(name)
	src := consume(p, in, name)
	out, s := newStream[Out](p, name, cfg.bufferSize)
	p.register(func() {
		defer close(out)
		ctx := p.ctx
		emit := func(v Out) error {
			if err := send(ctx, out, v); err != nil {
				return err
			}
			st.out.Add(1)
			return nil
		}
		err := safely(func() error { return fn(ctx, src, emit) })
		p.stageDone(st, &cfg, err)
		// Discard what fn left unread, so that upstream is not blocked.
		for {
			select {
			case _, ok := <-src:
				if !ok {
					cfg.logger.Debug("process finished", "stage", name)
					return
				}
			case <-ctx.Done():
				return
			}
		}
	})
	return s
}
