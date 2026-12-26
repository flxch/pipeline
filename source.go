package pipeline

import (
	"bufio"
	"context"
	"errors"
	"io"
	"time"
)

// A SourceFunc produces items by calling emit.  It returns nil when it has no
// more items.  emit blocks until the item is accepted and returns an error if
// the pipeline is aborted; the function should return that error.  ctx is
// cancelled by Stop as well as by an abort, so a source that loops forever
// must watch it.  An error returned by a source ends that source, and Wait
// reports it.
type SourceFunc[T any] func(ctx context.Context, emit func(T) error) error

// sourceImpl is the body of a source, as the pipeline runs it: like a
// SourceFunc, with an additional function skip to report an item that could not
// be decoded.
type sourceImpl[T any] func(ctx context.Context, emit func(T) error, skip func(item any, err error)) error

// AddSource adds a source that runs fn.  Its output is the returned stream.
func (p *Pipeline) AddSource[T any](name string, fn SourceFunc[T], opts ...Option) Stream[T] {
	cfg := p.stageConfig(opts)
	return addSource(p, name, cfg, func(ctx context.Context, emit func(T) error, _ func(any, error)) error {
		return fn(ctx, emit)
	})
}

// addSource registers a source stage that runs fn and returns its output
// stream.  fn gets p.srcCtx, so Stop ends it, whereas the pipeline's own
// context, which only an abort cancels, guards the sends: items already emitted
// are delivered during a Stop.  If the stage has a tick option, a ticker
// goroutine runs next to fn and is stopped before the output is closed.
func addSource[T any](p *Pipeline, name string, cfg config, fn sourceImpl[T]) Stream[T] {
	st := p.newStage(name)
	tick := resolveTick[T](p, name, &cfg, false)
	out, s := newStream[T](p, name, cfg.bufferSize)
	p.register(func() {
		defer close(out)
		emit := func(v T) error {
			if err := send(p.ctx, out, v); err != nil {
				return err
			}
			st.out.Add(1)
			return nil
		}
		skip := func(item any, err error) {
			if p.ctx.Err() == nil {
				p.itemError(st, &cfg, item, err)
			}
		}
		stopTick := func() {}
		userEmit := emit
		if tick != nil {
			userEmit, stopTick = sourceTick(p, st, &cfg, tick, emit)
		}
		err := safely(func() error { return fn(p.srcCtx, userEmit, skip) })
		stopTick() // before the output is closed
		p.stageDone(st, &cfg, err)
		cfg.logger.Debug("source finished", "stage", name)
	})
	return s
}

// AddReaderSource adds a source that reads from r and turns every Read result
// into one item with decode.  Because an io.Reader is a byte stream without
// message boundaries, this fits only readers that deliver whole messages per
// Read (a packet connection, or WithReadSize(1) as a byte stream); for text
// use AddScanSource.  decode receives a private copy of the bytes and may
// retain it.  Items that fail to decode are handled per the error policy.
//
// The source ends at io.EOF (the pipeline drains) or at another read error
// (the pipeline drains and Wait returns the error).  Reads happen in a helper
// goroutine, so Stop and aborts are not delayed by a blocked Read; the helper
// exits when the Read returns.  To release it, close the reader.
func (p *Pipeline) AddReaderSource[T any](name string, r io.Reader, decode func([]byte) (T, error), opts ...Option) Stream[T] {
	cfg := p.stageConfig(opts)
	buf := make([]byte, cfg.readSize)
	next := func() ([]byte, error) {
		n, err := r.Read(buf)
		if n > 0 {
			return append([]byte(nil), buf[:n]...), err
		}
		return nil, err
	}
	return addSource(p, name, cfg, pump(cfg, next, decode))
}

// AddScanSource is like AddReaderSource but splits the input into items with a
// bufio.Scanner using split (nil means lines).  Empty tokens are items.
func (p *Pipeline) AddScanSource[T any](name string, r io.Reader, split bufio.SplitFunc, decode func([]byte) (T, error), opts ...Option) Stream[T] {
	cfg := p.stageConfig(opts)
	sc := bufio.NewScanner(r)
	if split != nil {
		sc.Split(split)
	}
	next := func() ([]byte, error) {
		if sc.Scan() {
			b := make([]byte, len(sc.Bytes())) // non-nil even if empty
			copy(b, sc.Bytes())
			return b, nil
		}
		if err := sc.Err(); err != nil {
			return nil, err
		}
		return nil, io.EOF
	}
	return addSource(p, name, cfg, pump(cfg, next, decode))
}

// pump runs next in a helper goroutine and feeds the decoded results to emit,
// so that a blocking read cannot block the source's shutdown.  next returns
// data (nil: nothing read) and an error; data is processed before the error,
// as the io.Reader contract requires.
func pump[T any](cfg config, next func() ([]byte, error), decode func([]byte) (T, error)) sourceImpl[T] {
	type chunk struct {
		data []byte
		err  error
	}
	return func(ctx context.Context, emit func(T) error, skip func(any, error)) error {
		ch := make(chan chunk)
		quit := make(chan struct{})
		defer close(quit)
		go func() {
			for {
				data, err := next()
				select {
				case ch <- chunk{data, err}:
				case <-quit:
					return
				}
				if err != nil {
					return
				}
			}
		}()
		for {
			select {
			case c := <-ch:
				if c.data != nil {
					if v, err := decode(c.data); err != nil {
						skip(c.data, err)
					} else if err := emit(v); err != nil {
						return err
					}
				}
				switch {
				case errors.Is(c.err, io.EOF):
					return nil
				case c.err != nil:
					return c.err
				case c.data == nil && cfg.idleWait > 0:
					t := time.NewTimer(cfg.idleWait)
					select {
					case <-t.C:
					case <-ctx.Done():
						t.Stop()
						return ctx.Err()
					}
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}
