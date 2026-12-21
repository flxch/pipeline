package pipeline

import (
	"context"
	"fmt"
	"io"
	"sync"
)

// A StageFunc processes one input item and emits zero or more output items by
// calling emit.  emit blocks until the item is accepted and returns an error if
// the pipeline is aborted; the function should then return that error.  The
// function must not call emit after it returns.  If it returns an error or
// panics, the item is handled per the error policy.
type StageFunc[In, Out any] func(ctx context.Context, in In, emit func(Out) error) error

// AddStage adds a stage that applies fn to every item of in.  The stage ends
// when in is closed and drained, which closes the returned stream.
func (p *Pipeline) AddStage[In, Out any](name string, in Stream[In], fn StageFunc[In, Out], opts ...Option) Stream[Out] {
	cfg := p.stageConfig(opts)
	st := p.newStage(name)
	src := consume(p, in, name)
	out, s := newStream[Out](p, name, cfg.bufferSize)
	p.register(func() {
		runProcessor(p, st, cfg, src, out, fn)
		cfg.logger.Debug("stage finished", "stage", name)
	})
	return s
}

// AddMap adds a stage that transforms every item with fn (one output per
// input).
func (p *Pipeline) AddMap[In, Out any](name string, in Stream[In], fn func(ctx context.Context, in In) (Out, error), opts ...Option) Stream[Out] {
	return p.AddStage(name, in, func(ctx context.Context, v In, emit func(Out) error) error {
		o, err := fn(ctx, v)
		if err != nil {
			return err
		}
		return emit(o)
	}, opts...)
}

// AddFilter adds a stage that forwards only the items for which keep returns
// true.
func (p *Pipeline) AddFilter[T any](name string, in Stream[T], keep func(T) bool, opts ...Option) Stream[T] {
	return p.AddStage(name, in, func(_ context.Context, v T, emit func(T) error) error {
		if keep(v) {
			return emit(v)
		}
		return nil
	}, opts...)
}

// AddSink adds a final stage that calls fn for every item of in.
func (p *Pipeline) AddSink[In any](name string, in Stream[In], fn func(ctx context.Context, in In) error, opts ...Option) {
	cfg := p.stageConfig(opts)
	st := p.newStage(name)
	src := consume(p, in, name)
	p.register(func() {
		runProcessor(p, st, cfg, src, nil, func(ctx context.Context, v In, _ func(struct{}) error) error {
			return fn(ctx, v)
		})
		cfg.logger.Debug("sink finished", "stage", name)
	})
}

// AddWriterSink adds a sink that encodes every item to bytes and writes them
// to w.  Items that encode to nil or an empty slice are skipped.  Writes are
// sequential, in stream order.
func (p *Pipeline) AddWriterSink[In any](name string, in Stream[In], w io.Writer, encode func(In) ([]byte, error), opts ...Option) {
	p.AddSink(name, in, func(_ context.Context, v In) error {
		b, err := encode(v)
		if err != nil || len(b) == 0 {
			return err
		}
		_, err = w.Write(b)
		return err
	}, append(opts, WithWorkers(1))...)
}

// Merge combines several streams of the same type into one (fan-in).  The
// relative order of items from different inputs is not defined.
func (p *Pipeline) Merge[T any](name string, ins ...Stream[T]) Stream[T] {
	cfg := p.stageConfig(nil)
	st := p.newStage(name)
	chans := make([]<-chan T, len(ins))
	for i, in := range ins {
		chans[i] = consume(p, in, name)
	}
	out, s := newStream[T](p, name, cfg.bufferSize)
	p.register(func() {
		defer close(out)
		var wg sync.WaitGroup
		for _, c := range chans {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case v, ok := <-c:
						if !ok {
							return
						}
						st.in.Add(1)
						if send(p.ctx, out, v) != nil {
							return
						}
						st.out.Add(1)
					case <-p.ctx.Done():
						return
					}
				}
			}()
		}
		wg.Wait()
	})
	return s
}

// Tee copies every item of in to n output streams (fan-out).  Items are
// delivered to the outputs one after the other, so the slowest consumer sets
// the pace.  Each output must be consumed.
func (p *Pipeline) Tee[T any](name string, in Stream[T], n int, opts ...Option) []Stream[T] {
	cfg := p.stageConfig(opts)
	st := p.newStage(name)
	src := consume(p, in, name)
	outs := make([]chan T, n)
	streams := make([]Stream[T], n)
	for i := range outs {
		outs[i], streams[i] = newStream[T](p, fmt.Sprintf("%s/%d", name, i), cfg.bufferSize)
	}
	p.register(func() {
		defer func() {
			for _, o := range outs {
				close(o)
			}
		}()
		for {
			select {
			case v, ok := <-src:
				if !ok {
					return
				}
				st.in.Add(1)
				for _, o := range outs {
					if send(p.ctx, o, v) != nil {
						return
					}
				}
				st.out.Add(1)
			case <-p.ctx.Done():
				return
			}
		}
	})
	return streams
}

// runProcessor is the engine of stages and sinks.  out is nil for a sink.
func runProcessor[In, Out any](p *Pipeline, st *stage, cfg config, in <-chan In, out chan Out, fn StageFunc[In, Out]) {
	if out != nil {
		defer close(out)
	}
	ctx := p.ctx
	emit := func(v Out) error {
		if out == nil {
			return errNoOutput
		}
		if err := send(ctx, out, v); err != nil {
			return err
		}
		st.out.Add(1)
		return nil
	}
	handle := func(item In, emit func(Out) error) {
		st.in.Add(1)
		err := safely(func() error { return fn(ctx, item, emit) })
		if err != nil && ctx.Err() == nil {
			p.itemError(st, &cfg, item, err)
		}
	}
	loop := func() {
		for {
			select {
			case item, ok := <-in:
				if !ok {
					return
				}
				handle(item, emit)
			case <-ctx.Done():
				return
			}
		}
	}

	switch {
	case cfg.workers == 1:
		loop()
	case cfg.ordered && out != nil:
		runOrdered(ctx, cfg.workers, in, handle, emit)
	default:
		var wg sync.WaitGroup
		for range cfg.workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				loop()
			}()
		}
		wg.Wait()
	}
}

// runOrdered runs handle on several workers but emits the results in input
// order.  Workers collect the outputs of an item in a slice; a collector
// forwards the slices in the order the items were dispatched.
func runOrdered[In, Out any](ctx context.Context, workers int, in <-chan In, handle func(In, func(Out) error), emit func(Out) error) {
	type job struct {
		item In
		res  chan []Out
	}
	queue := make(chan chan []Out, workers) // result slots in dispatch order
	jobs := make(chan job)

	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				var outs []Out
				handle(j.item, func(v Out) error { outs = append(outs, v); return nil })
				j.res <- outs
			}
		}()
	}

	collected := make(chan struct{})
	go func() {
		defer close(collected)
		failed := false
		for res := range queue {
			outs := <-res
			for _, v := range outs {
				if failed {
					break
				}
				failed = emit(v) != nil
			}
		}
	}()

	dispatch := func(item In) bool {
		res := make(chan []Out, 1)
		select {
		case queue <- res:
		case <-ctx.Done():
			return false
		}
		select {
		case jobs <- job{item, res}:
			return true
		case <-ctx.Done():
			res <- nil // fill the slot so that the collector does not wait for it
			return false
		}
	}
dispatching:
	for {
		select {
		case item, ok := <-in:
			if !ok || !dispatch(item) {
				break dispatching
			}
		case <-ctx.Done():
			break dispatching
		}
	}
	close(jobs)
	wg.Wait()
	close(queue)
	<-collected
}
