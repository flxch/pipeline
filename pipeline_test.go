package pipeline_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"iter"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/flxch/pipeline"
)

func wait(t *testing.T, p *pipeline.Pipeline) error {
	t.Helper()
	ch := make(chan error, 1)
	go func() { ch <- p.Wait() }()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Wait timed out")
		return nil
	}
}

func start(t *testing.T, p *pipeline.Pipeline) {
	t.Helper()
	if err := p.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func counter(n int) pipeline.SourceFunc[int] {
	return func(ctx context.Context, emit func(int) error) error {
		for i := 0; i < n; i++ {
			if err := emit(i); err != nil {
				return err
			}
		}
		return nil
	}
}

func forever(emitted *atomic.Int64) pipeline.SourceFunc[int] {
	return func(ctx context.Context, emit func(int) error) error {
		for i := 0; ; i++ {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := emit(i); err != nil {
				return err
			}
			emitted.Add(1)
		}
	}
}

// collect adds a sink that stores all items.  Read the result after Wait.
func collect[T any](p *pipeline.Pipeline, name string, in pipeline.Stream[T]) *[]T {
	var got []T
	p.AddSink(name, in, func(_ context.Context, v T) error {
		got = append(got, v)
		return nil
	})
	return &got
}

func identity(_ context.Context, n int) (int, error) { return n, nil }

func TestOrderedWorkers(t *testing.T) {
	p := pipeline.New()
	src := p.AddSource("src", counter(200))
	sq := p.AddMap("sq", src, func(_ context.Context, n int) (int, error) {
		time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
		return n * n, nil
	}, pipeline.WithWorkers(8), pipeline.WithOrdered())
	got := collect(p, "sink", sq)
	start(t, p)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	if len(*got) != 200 {
		t.Fatalf("got %d items, want 200", len(*got))
	}
	for i, v := range *got {
		if v != i*i {
			t.Fatalf("item %d = %d, want %d", i, v, i*i)
		}
	}
}

func TestUnorderedWorkers(t *testing.T) {
	p := pipeline.New()
	src := p.AddSource("src", counter(200))
	m := p.AddMap("map", src, identity, pipeline.WithWorkers(8))
	got := collect(p, "sink", m)
	start(t, p)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	slices.Sort(*got)
	if len(*got) != 200 || (*got)[0] != 0 || (*got)[199] != 199 {
		t.Fatalf("unexpected result: %v", *got)
	}
}

func TestFailFast(t *testing.T) {
	boom := errors.New("boom")
	var emitted atomic.Int64
	p := pipeline.New(pipeline.WithErrorPolicy(pipeline.FailFast))
	src := p.AddSource("src", forever(&emitted))
	m := p.AddMap("map", src, func(_ context.Context, n int) (int, error) {
		if n == 5 {
			return 0, boom
		}
		return n, nil
	})
	collect(p, "sink", m)
	start(t, p)
	err := wait(t, p)
	if !errors.Is(err, boom) {
		t.Fatalf("Wait = %v, want boom", err)
	}
	var se *pipeline.StageError
	if !errors.As(err, &se) || se.Stage != "map" {
		t.Fatalf("want StageError for map, got %v", err)
	}
}

func TestSkipItem(t *testing.T) {
	var hook atomic.Int64
	p := pipeline.New(pipeline.WithOnError(func(ev pipeline.ErrorEvent) { hook.Add(1) }))
	src := p.AddSource("src", counter(10))
	m := p.AddMap("map", src, func(_ context.Context, n int) (int, error) {
		if n%2 == 1 {
			return 0, errors.New("odd")
		}
		return n, nil
	})
	got := collect(p, "sink", m)
	start(t, p)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	if len(*got) != 5 || hook.Load() != 5 {
		t.Fatalf("got %d items, %d hook calls; want 5 and 5", len(*got), hook.Load())
	}
	for _, s := range p.Stats() {
		if s.Name == "map" && (s.In != 10 || s.Out != 5 || s.Errors != 5) {
			t.Fatalf("unexpected stats %+v", s)
		}
	}
}

func TestPanicRecovered(t *testing.T) {
	var panics atomic.Int64
	p := pipeline.New(pipeline.WithOnError(func(ev pipeline.ErrorEvent) {
		var pe *pipeline.PanicError
		if errors.As(ev.Err, &pe) {
			panics.Add(1)
		}
	}))
	src := p.AddSource("src", counter(5))
	m := p.AddMap("map", src, func(_ context.Context, n int) (int, error) {
		if n == 2 {
			panic("bad item")
		}
		return n, nil
	})
	got := collect(p, "sink", m)
	start(t, p)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	if panics.Load() != 1 || len(*got) != 4 {
		t.Fatalf("panics=%d items=%d, want 1 and 4", panics.Load(), len(*got))
	}
}

func TestGracefulStopDrains(t *testing.T) {
	var emitted atomic.Int64
	p := pipeline.New()
	src := p.AddSource("src", forever(&emitted))
	m := p.AddMap("map", src, identity, pipeline.WithWorkers(4), pipeline.WithOrdered())
	got := collect(p, "sink", m)
	start(t, p)
	time.Sleep(20 * time.Millisecond)
	p.Stop()
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	if int64(len(*got)) != emitted.Load() || emitted.Load() == 0 {
		t.Fatalf("sink got %d items, source emitted %d", len(*got), emitted.Load())
	}
}

func TestShutdownTimeoutAborts(t *testing.T) {
	var emitted atomic.Int64
	p := pipeline.New()
	src := p.AddSource("src", forever(&emitted))
	got := make(chan struct{}, 1)
	p.AddSink("stuck", src, func(ctx context.Context, _ int) error {
		select {
		case got <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	})
	start(t, p)
	<-got // the sink is now blocked inside its function
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	began := time.Now()
	err := p.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want deadline exceeded", err)
	}
	if time.Since(began) > 2*time.Second {
		t.Fatal("Shutdown took too long")
	}
}

func TestAbort(t *testing.T) {
	var emitted atomic.Int64
	p := pipeline.New()
	src := p.AddSource("src", forever(&emitted))
	collect(p, "sink", src)
	start(t, p)
	p.Abort()
	if err := wait(t, p); !errors.Is(err, pipeline.ErrAborted) {
		t.Fatalf("Wait = %v, want ErrAborted", err)
	}
}

func TestParentContextCancel(t *testing.T) {
	var emitted atomic.Int64
	p := pipeline.New()
	src := p.AddSource("src", forever(&emitted))
	collect(p, "sink", src)
	ctx, cancel := context.WithCancel(context.Background())
	if err := p.Start(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := wait(t, p); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait = %v, want context.Canceled", err)
	}
}

func TestBlockedReaderDoesNotBlockStop(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close() // releases the helper goroutine
	p := pipeline.New()
	src := p.AddReaderSource("reader", pr, func(b []byte) (string, error) { return string(b), nil })
	collect(p, "sink", src)
	start(t, p)
	p.Stop()
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
}

func TestReaderErrorIsReported(t *testing.T) {
	boom := errors.New("read failed")
	pr, pw := io.Pipe()
	pw.CloseWithError(boom)
	p := pipeline.New()
	src := p.AddReaderSource("reader", pr, func(b []byte) (string, error) { return string(b), nil })
	collect(p, "sink", src)
	start(t, p)
	if err := wait(t, p); !errors.Is(err, boom) {
		t.Fatalf("Wait = %v, want read error", err)
	}
}

func TestScanSource(t *testing.T) {
	p := pipeline.New()
	src := p.AddScanSource("lines", strings.NewReader("a\n\nb\nc"), bufio.ScanLines,
		func(b []byte) (string, error) { return string(b), nil })
	got := collect(p, "sink", src)
	start(t, p)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	if want := []string{"a", "", "b", "c"}; !slices.Equal(*got, want) {
		t.Fatalf("got %q, want %q", *got, want)
	}
}

func TestValidation(t *testing.T) {
	t.Run("unconsumed", func(t *testing.T) {
		p := pipeline.New()
		p.AddSource("src", counter(1))
		if err := p.Start(context.Background()); !errors.Is(err, pipeline.ErrUnconsumed) {
			t.Fatalf("Start = %v", err)
		}
	})
	t.Run("duplicate name", func(t *testing.T) {
		p := pipeline.New()
		a := p.AddSource("x", counter(1))
		b := p.AddSource("x", counter(1))
		collect(p, "s1", a)
		collect(p, "s2", b)
		if err := p.Start(context.Background()); !errors.Is(err, pipeline.ErrDuplicateName) {
			t.Fatalf("Start = %v", err)
		}
	})
	t.Run("stream reused", func(t *testing.T) {
		p := pipeline.New()
		a := p.AddSource("src", counter(1))
		collect(p, "s1", a)
		collect(p, "s2", a)
		if err := p.Start(context.Background()); !errors.Is(err, pipeline.ErrStreamReused) {
			t.Fatalf("Start = %v", err)
		}
	})
	t.Run("lifecycle", func(t *testing.T) {
		p := pipeline.New()
		if err := p.Wait(); !errors.Is(err, pipeline.ErrNotStarted) {
			t.Fatalf("Wait = %v", err)
		}
		collect(p, "sink", p.AddSource("src", counter(1)))
		start(t, p)
		if err := p.Start(context.Background()); !errors.Is(err, pipeline.ErrStarted) {
			t.Fatalf("second Start = %v", err)
		}
		wait(t, p)
	})
}

func TestTeeAndMerge(t *testing.T) {
	p := pipeline.New()
	src := p.AddSource("src", counter(50))
	outs := p.Tee("tee", src, 2)
	a := p.AddMap("a", outs[0], identity)
	b := p.AddMap("b", outs[1], identity)
	got := collect(p, "sink", p.Merge("merge", a, b))
	start(t, p)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	slices.Sort(*got)
	if len(*got) != 100 {
		t.Fatalf("got %d items, want 100", len(*got))
	}
	for i := 0; i < 50; i++ {
		if (*got)[2*i] != i || (*got)[2*i+1] != i {
			t.Fatalf("item %d not duplicated: %v", i, *got)
		}
	}
}

func TestProcessBatchFlush(t *testing.T) {
	p := pipeline.New(pipeline.WithBufferSize(0))
	src := p.AddSource("src", counter(10))
	batches := p.AddProcess("batch", src, func(_ context.Context, in iter.Seq[int], emit func([]int) error) error {
		var cur []int
		for v := range in {
			cur = append(cur, v)
			if len(cur) == 3 {
				if err := emit(cur); err != nil {
					return err
				}
				cur = nil
			}
		}
		if len(cur) > 0 { // end of stream: flush
			return emit(cur)
		}
		return nil
	})
	got := collect(p, "sink", batches)
	start(t, p)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	want := [][]int{{0, 1, 2}, {3, 4, 5}, {6, 7, 8}, {9}}
	if len(*got) != len(want) {
		t.Fatalf("got %v, want %v", *got, want)
	}
	for i := range want {
		if !slices.Equal((*got)[i], want[i]) {
			t.Fatalf("got %v, want %v", *got, want)
		}
	}
	for _, s := range p.Stats() {
		if s.Name == "batch" && (s.In != 10 || s.Out != 4) {
			t.Fatalf("unexpected stats %+v", s)
		}
	}
}

func TestProcessEarlyReturnDrainsInput(t *testing.T) {
	p := pipeline.New(pipeline.WithBufferSize(0))
	src := p.AddSource("src", counter(1000))
	firstTwo := p.AddProcess("first2", src, func(_ context.Context, in iter.Seq[int], emit func(int) error) error {
		n := 0
		for v := range in {
			if err := emit(v); err != nil {
				return err
			}
			if n++; n == 2 {
				return nil // leave the rest of the input unread
			}
		}
		return nil
	})
	got := collect(p, "sink", firstTwo)
	start(t, p)
	if err := wait(t, p); err != nil { // would hang if the rest of the input were not drained
		t.Fatal(err)
	}
	if !slices.Equal(*got, []int{0, 1}) {
		t.Fatalf("got %v", *got)
	}
}

func TestProcessErrorAndPanic(t *testing.T) {
	boom := errors.New("boom")
	for name, fn := range map[string]pipeline.ProcessFunc[int, int]{
		"error": func(context.Context, iter.Seq[int], func(int) error) error { return boom },
		"panic": func(context.Context, iter.Seq[int], func(int) error) error { panic("kaboom") },
	} {
		t.Run(name, func(t *testing.T) {
			p := pipeline.New(pipeline.WithBufferSize(0))
			src := p.AddSource("src", counter(100))
			collect(p, "sink", p.AddProcess("proc", src, fn))
			start(t, p)
			err := wait(t, p)
			var se *pipeline.StageError
			if !errors.As(err, &se) || se.Stage != "proc" {
				t.Fatalf("Wait = %v, want StageError for proc", err)
			}
			var pe *pipeline.PanicError
			if (name == "error" && !errors.Is(err, boom)) || (name == "panic" && !errors.As(err, &pe)) {
				t.Fatalf("Wait = %v", err)
			}
		})
	}
}

func TestProcessAbort(t *testing.T) {
	var emitted atomic.Int64
	p := pipeline.New()
	src := p.AddSource("src", forever(&emitted))
	id := p.AddProcess("id", src, func(_ context.Context, in iter.Seq[int], emit func(int) error) error {
		for v := range in {
			if err := emit(v); err != nil {
				return err
			}
		}
		return nil
	})
	p.AddSink("stuck", id, func(ctx context.Context, _ int) error {
		<-ctx.Done()
		return ctx.Err()
	})
	start(t, p)
	time.Sleep(20 * time.Millisecond)
	p.Abort()
	if err := wait(t, p); !errors.Is(err, pipeline.ErrAborted) {
		t.Fatalf("Wait = %v, want ErrAborted", err)
	}
}
