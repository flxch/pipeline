package pipeline_test

import (
	"bufio"
	"context"
	"errors"
	"io"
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
	got := collect(p, "sink", p.Merge("merge", []pipeline.Stream[int]{a, b}))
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
	batches := p.AddProcess("batch", src, func(ctx context.Context, in <-chan int, emit func([]int) error) error {
		var cur []int
		for v := range pipeline.Seq(ctx, in) {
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
		if s.Name == "batch" && s.Out != 4 {
			t.Fatalf("unexpected stats %+v", s)
		}
	}
}

func TestProcessEarlyReturnDrainsInput(t *testing.T) {
	p := pipeline.New(pipeline.WithBufferSize(0))
	src := p.AddSource("src", counter(1000))
	firstTwo := p.AddProcess("first2", src, func(ctx context.Context, in <-chan int, emit func(int) error) error {
		n := 0
		for v := range pipeline.Seq(ctx, in) {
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
		"error": func(context.Context, <-chan int, func(int) error) error { return boom },
		"panic": func(context.Context, <-chan int, func(int) error) error { panic("kaboom") },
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
	id := p.AddProcess("id", src, func(ctx context.Context, in <-chan int, emit func(int) error) error {
		for v := range pipeline.Seq(ctx, in) {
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

// A process stage that owns the raw channel can wait for the input together
// with a timer: it flushes a partial batch when the input is idle.
func TestProcessWaitsForTimerAndInput(t *testing.T) {
	p := pipeline.New(pipeline.WithBufferSize(0))
	feed := make(chan int)
	src := p.AddSource("src", func(ctx context.Context, emit func(int) error) error {
		for v := range feed {
			if err := emit(v); err != nil {
				return err
			}
		}
		return nil
	})
	batches := p.AddProcess("batch", src, func(ctx context.Context, in <-chan int, emit func([]int) error) error {
		var cur []int
		idle := time.NewTimer(20 * time.Millisecond)
		defer idle.Stop()
		flush := func() error {
			if len(cur) == 0 {
				return nil
			}
			err := emit(cur)
			cur = nil
			return err
		}
		for {
			select {
			case v, ok := <-in:
				if !ok {
					return flush()
				}
				cur = append(cur, v)
				idle.Reset(20 * time.Millisecond)
			case <-idle.C:
				if err := flush(); err != nil {
					return err
				}
				idle.Reset(20 * time.Millisecond)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	got := collect(p, "sink", batches)
	start(t, p)
	feed <- 1
	feed <- 2
	time.Sleep(100 * time.Millisecond) // idle: the batch {1, 2} is flushed by the timer
	feed <- 3
	close(feed)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	want := [][]int{{1, 2}, {3}}
	if len(*got) != 2 || !slices.Equal((*got)[0], want[0]) || !slices.Equal((*got)[1], want[1]) {
		t.Fatalf("got %v, want %v", *got, want)
	}
}

func TestSeq(t *testing.T) {
	in := make(chan int, 5)
	for i := range 5 {
		in <- i
	}
	close(in)
	var got []int
	for v := range pipeline.Seq(context.Background(), in) {
		if v == 3 {
			break
		}
		got = append(got, v)
	}
	if !slices.Equal(got, []int{0, 1, 2}) {
		t.Fatalf("got %v", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range pipeline.Seq(ctx, make(chan int)) { // never ready; ends because ctx is done
		t.Fatal("unexpected item")
	}
}

func TestMergeOptions(t *testing.T) {
	p := pipeline.New()
	a := p.AddSource("a", counter(5))
	b := p.AddSource("b", counter(5))
	got := collect(p, "sink", p.Merge("merge", []pipeline.Stream[int]{a, b}, pipeline.WithBufferSize(0)))
	start(t, p)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	if len(*got) != 10 {
		t.Fatalf("got %v", *got)
	}
}

// ---- Ticks ----

// feedSource returns a source that emits the values sent to feed.
func feedSource(feed chan int) pipeline.SourceFunc[int] {
	return func(ctx context.Context, emit func(int) error) error {
		for v := range feed {
			if err := emit(v); err != nil {
				return err
			}
		}
		return nil
	}
}

func TestTickStagePeriodic(t *testing.T) {
	p := pipeline.New(pipeline.WithBufferSize(0))
	feed := make(chan int)
	src := p.AddSource("src", feedSource(feed))
	var calls atomic.Int64
	out := p.AddMap("map", src, func(_ context.Context, v int) (int, error) { return v, nil },
		pipeline.WithTick(5*time.Millisecond, func() (int, bool) {
			n := calls.Add(1)
			if n%2 == 0 {
				return 0, false // skipped tick: nothing is sent
			}
			return -1, true
		}))
	got := collect(p, "sink", out)
	start(t, p)
	feed <- 7
	time.Sleep(100 * time.Millisecond)
	close(feed)
	if err := wait(t, p); err != nil { // the tick stops when the input is closed
		t.Fatal(err)
	}
	ticks := 0
	for _, v := range *got {
		if v == -1 {
			ticks++
		}
	}
	if (*got)[0] != 7 || ticks < 3 || ticks > int(calls.Load()) {
		t.Fatalf("got %v with %d tick calls", *got, calls.Load())
	}
	for _, s := range p.Stats() {
		if s.Name == "map" && int(s.Out) != len(*got) {
			t.Fatalf("stats %+v, got %d items", s, len(*got))
		}
	}
}

func TestTickStageIdleOnlyWhenIdle(t *testing.T) {
	p := pipeline.New(pipeline.WithBufferSize(0))
	feed := make(chan int)
	src := p.AddSource("src", feedSource(feed))
	out := p.AddMap("map", src, func(_ context.Context, v int) (int, error) { return v, nil },
		pipeline.WithIdleTick(40*time.Millisecond, func() (int, bool) { return -1, true }))
	got := collect(p, "sink", out)
	start(t, p)
	deadline := time.Now().Add(150 * time.Millisecond)
	n := 0
	for time.Now().Before(deadline) { // constant load: the stage is never idle for 40 ms
		feed <- n
		n++
		time.Sleep(time.Millisecond)
	}
	time.Sleep(120 * time.Millisecond) // idle now
	close(feed)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	ticks, firstTick := 0, -1
	for i, v := range *got {
		if v == -1 {
			ticks++
			if firstTick < 0 {
				firstTick = i
			}
		}
	}
	if ticks == 0 || firstTick < n { // no tick before all n items had been delivered
		t.Fatalf("%d ticks, first at %d, %d items", ticks, firstTick, n)
	}
}

func TestTickSource(t *testing.T) {
	p := pipeline.New(pipeline.WithBufferSize(0))
	src := p.AddSource("src", func(ctx context.Context, emit func(int) error) error {
		<-ctx.Done() // a quiet source
		return nil
	}, pipeline.WithTick(5*time.Millisecond, func() (int, bool) { return 1, true }))
	got := collect(p, "sink", src)
	start(t, p)
	time.Sleep(60 * time.Millisecond)
	p.Stop() // the source's context is canceled: the source and its ticks end, the pipeline drains
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	if len(*got) < 3 {
		t.Fatalf("got %d ticks", len(*got))
	}
}

func TestTickSink(t *testing.T) {
	p := pipeline.New(pipeline.WithBufferSize(0))
	feed := make(chan int)
	src := p.AddSource("src", feedSource(feed))
	var flushes, items atomic.Int64
	p.AddSink("sink", src, func(_ context.Context, v int) error {
		items.Add(1)
		return nil
	}, pipeline.WithSinkIdleTick(10*time.Millisecond, func() error {
		flushes.Add(1)
		return nil
	}))
	start(t, p)
	feed <- 1
	feed <- 2
	time.Sleep(80 * time.Millisecond)
	close(feed)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
	if items.Load() != 2 || flushes.Load() < 2 {
		t.Fatalf("%d items, %d flushes", items.Load(), flushes.Load())
	}
}

func TestTickBuildErrors(t *testing.T) {
	ok := pipeline.WithTick(time.Millisecond, func() (int, bool) { return 0, true })
	cases := map[string]func(p *pipeline.Pipeline, src pipeline.Stream[int]){
		"wrong type": func(p *pipeline.Pipeline, src pipeline.Stream[int]) {
			collect(p, "sink", p.AddMap("m", src, func(_ context.Context, v int) (int, error) { return v, nil },
				pipeline.WithTick(time.Millisecond, func() (string, bool) { return "", true })))
		},
		"zero interval": func(p *pipeline.Pipeline, src pipeline.Stream[int]) {
			collect(p, "sink", p.AddMap("m", src, func(_ context.Context, v int) (int, error) { return v, nil },
				pipeline.WithTick(0, func() (int, bool) { return 0, true })))
		},
		"several workers": func(p *pipeline.Pipeline, src pipeline.Stream[int]) {
			collect(p, "sink", p.AddMap("m", src, func(_ context.Context, v int) (int, error) { return v, nil },
				ok, pipeline.WithWorkers(2)))
		},
		"sink with stage tick": func(p *pipeline.Pipeline, src pipeline.Stream[int]) {
			p.AddSink("sink", src, func(context.Context, int) error { return nil }, ok)
		},
		"stage with sink tick": func(p *pipeline.Pipeline, src pipeline.Stream[int]) {
			collect(p, "sink", p.AddMap("m", src, func(_ context.Context, v int) (int, error) { return v, nil },
				pipeline.WithSinkTick(time.Millisecond, func() error { return nil })))
		},
		"process": func(p *pipeline.Pipeline, src pipeline.Stream[int]) {
			collect(p, "sink", p.AddProcess("proc", src, func(ctx context.Context, in <-chan int, emit func(int) error) error {
				for v := range pipeline.Seq(ctx, in) {
					emit(v)
				}
				return nil
			}, ok))
		},
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			p := pipeline.New()
			build(p, p.AddSource("src", counter(1)))
			if err := p.Start(context.Background()); err == nil {
				t.Fatal("Start accepted the tick option")
			}
		})
	}
	t.Run("type mismatch wraps ErrOptionType", func(t *testing.T) {
		p := pipeline.New()
		src := p.AddSource("src", counter(1))
		collect(p, "sink", p.AddMap("m", src, func(_ context.Context, v int) (int, error) { return v, nil },
			pipeline.WithTick(time.Millisecond, func() (string, bool) { return "", true })))
		if err := p.Start(context.Background()); !errors.Is(err, pipeline.ErrOptionType) {
			t.Fatalf("Start = %v", err)
		}
	})
	t.Run("pipeline default", func(t *testing.T) {
		p := pipeline.New(ok)
		collect(p, "sink", p.AddSource("src", counter(1)))
		if err := p.Start(context.Background()); !errors.Is(err, pipeline.ErrOptionType) {
			t.Fatalf("Start = %v", err)
		}
	})
}

// ---- Merge with minimum of marks ----

type msg struct {
	mark bool
	ts   int
}

func TestMergeMin(t *testing.T) {
	p := pipeline.New(pipeline.WithBufferSize(0))
	feedA, feedB := make(chan msg), make(chan msg)
	feeder := func(feed chan msg) pipeline.SourceFunc[msg] {
		return func(ctx context.Context, emit func(msg) error) error {
			for m := range feed {
				if err := emit(m); err != nil {
					return err
				}
			}
			return nil
		}
	}
	a := p.AddSource("a", feeder(feedA))
	b := p.AddSource("b", feeder(feedB))
	merged := p.Merge("merge", []pipeline.Stream[msg]{a, b}, pipeline.WithMergeMin(
		func(m msg) (int, bool) { return m.ts, m.mark },
		func(ts int) msg { return msg{mark: true, ts: ts} },
		func(x, y int) int { return x - y },
	))
	results := make(chan msg, 100)
	p.AddSink("sink", merged, func(_ context.Context, m msg) error { results <- m; return nil })
	start(t, p)

	expect := func(want msg) {
		t.Helper()
		select {
		case got := <-results:
			if got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("no item, want %+v", want)
		}
	}
	expectNone := func() {
		t.Helper()
		select {
		case got := <-results:
			t.Fatalf("unexpected %+v", got)
		case <-time.After(50 * time.Millisecond):
		}
	}

	feedA <- msg{ts: 1} // items pass immediately
	expect(msg{ts: 1})
	feedA <- msg{mark: true, ts: 5} // B has no mark yet: nothing
	expectNone()
	feedB <- msg{mark: true, ts: 3} // min(5, 3) = 3
	expect(msg{mark: true, ts: 3})
	feedA <- msg{mark: true, ts: 10} // min(10, 3) = 3: not new
	feedA <- msg{mark: true, ts: 2}  // outdated for A
	expectNone()
	feedB <- msg{mark: true, ts: 8} // min(10, 8) = 8
	expect(msg{mark: true, ts: 8})
	close(feedB) // B ends: the minimum is A's 10
	expect(msg{mark: true, ts: 10})
	close(feedA)
	if err := wait(t, p); err != nil {
		t.Fatal(err)
	}
}

func TestMergeMinTypeMismatch(t *testing.T) {
	p := pipeline.New()
	a := p.AddSource("a", counter(1))
	b := p.AddSource("b", counter(1))
	collect(p, "sink", p.Merge("merge", []pipeline.Stream[int]{a, b}, pipeline.WithMergeMin(
		func(m msg) (int, bool) { return m.ts, m.mark },
		func(ts int) msg { return msg{} },
		func(x, y int) int { return x - y },
	)))
	if err := p.Start(context.Background()); !errors.Is(err, pipeline.ErrOptionType) {
		t.Fatalf("Start = %v", err)
	}
}
