package pipeline

import (
	"context"
	"iter"
)

// A ProcessFunc is the body of a process stage.  It is called once and
// receives the whole input stream as an iterator, which ends when the input is
// closed and drained or when the pipeline is aborted.  The function emits
// output items by calling emit, which blocks until the item is accepted and
// returns an error if the pipeline is aborted; the function should then
// return that error.  When the iterator has ended, the function can still emit
// (for example, to flush buffered state) before it returns.
//
// The function must not use the iterator or emit after it returns, and it must
// not iterate over the input from more than one goroutine at a time.  Input
// items it does not consume are discarded after it returns, so that upstream
// stages never block on a finished process.
//
// An error returned by the function (or a panic) ends the stage: the rest of
// the input is discarded, the output is closed, and Wait returns the error.
type ProcessFunc[In, Out any] func(ctx context.Context, in iter.Seq[In], emit func(Out) error) error

// AddProcess adds a stage that owns its whole input stream.  Use it for state
// that does not fit the item-by-item model of AddStage: batching, windowing,
// deduplication, joins, or wrapping an algorithm that works on channels.  fn
// runs in its own goroutine; the stage ends when fn returns, which closes the
// returned stream.
func (p *Pipeline) AddProcess[In, Out any](name string, in Stream[In], fn ProcessFunc[In, Out], opts ...Option) Stream[Out] {
	cfg := p.stageConfig(opts)
	st := p.newStage(name)
	src := consume(p, in, name)
	out, s := newStream[Out](p, name, cfg.bufferSize)
	p.register(func() {
		defer close(out)
		ctx := p.ctx
		seq := func(yield func(In) bool) {
			for {
				select {
				case v, ok := <-src:
					if !ok {
						return
					}
					st.in.Add(1)
					if !yield(v) {
						return
					}
				case <-ctx.Done():
					return
				}
			}
		}
		emit := func(v Out) error {
			if err := send(ctx, out, v); err != nil {
				return err
			}
			st.out.Add(1)
			return nil
		}
		err := safely(func() error { return fn(ctx, seq, emit) })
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
