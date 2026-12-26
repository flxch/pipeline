package pipeline_test

import (
	"context"
	"testing"
	"time"

	"github.com/flxch/pipeline"
)

// benchMap measures a pipeline source -> map -> sink over b.N items.
func benchMap(b *testing.B, opts ...pipeline.Option) {
	b.ReportAllocs()
	p := pipeline.New(pipeline.WithBufferSize(64))
	src := p.AddSource("src", counter(b.N))
	m := p.AddMap("map", src, func(_ context.Context, v int) (int, error) { return v, nil }, opts...)
	p.AddSink("sink", m, func(context.Context, int) error { return nil })
	b.ResetTimer()
	if err := p.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	if err := p.Wait(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkMapPlain(b *testing.B) { benchMap(b) }

func BenchmarkMapPeriodicTick(b *testing.B) {
	benchMap(b, pipeline.WithTick(time.Second, func() (int, bool) { return 0, false }))
}

func BenchmarkMapIdleTick(b *testing.B) {
	benchMap(b, pipeline.WithIdleTick(time.Second, func() (int, bool) { return 0, false }))
}

func BenchmarkProcessSeq(b *testing.B) {
	b.ReportAllocs()
	p := pipeline.New(pipeline.WithBufferSize(64))
	src := p.AddSource("src", counter(b.N))
	m := p.AddProcess("proc", src, func(ctx context.Context, in <-chan int, emit func(int) error) error {
		for v := range pipeline.Seq(ctx, in) {
			if err := emit(v); err != nil {
				return err
			}
		}
		return nil
	})
	p.AddSink("sink", m, func(context.Context, int) error { return nil })
	b.ResetTimer()
	if err := p.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	if err := p.Wait(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkProcessRawChannel(b *testing.B) {
	b.ReportAllocs()
	p := pipeline.New(pipeline.WithBufferSize(64))
	src := p.AddSource("src", counter(b.N))
	m := p.AddProcess("proc", src, func(ctx context.Context, in <-chan int, emit func(int) error) error {
		for {
			select {
			case v, ok := <-in: // fast path
				if !ok {
					return nil
				}
				if err := emit(v); err != nil {
					return err
				}
				continue
			default:
			}
			select {
			case v, ok := <-in:
				if !ok {
					return nil
				}
				if err := emit(v); err != nil {
					return err
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	p.AddSink("sink", m, func(context.Context, int) error { return nil })
	b.ResetTimer()
	if err := p.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	if err := p.Wait(); err != nil {
		b.Fatal(err)
	}
}
