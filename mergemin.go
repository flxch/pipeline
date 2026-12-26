package pipeline

import (
	"fmt"
	"sync"
)

// mergeMiner is the state of a Merge with WithMergeMin.  It is generic over the
// item type only, so that Merge does not need to know the type of the
// timestamps.
type mergeMiner[D any] interface {
	// handle processes item v of input i.  An ordinary item is passed to send
	// unchanged.  A mark is not passed on; if it advances the minimum over
	// the inputs, the new minimum is sent as a mark instead.
	handle(i int, v D, send func(D) error) error
	// closed tells that input i has ended, which may advance the minimum.
	closed(i int, send func(D) error) error
}

// mergeMinSpec creates the mergeMiner of a Merge with the given number of
// inputs.  It is what WithMergeMin stores in the config (as any).
type mergeMinSpec[D any] func(inputs int) mergeMiner[D]

// WithMergeMin makes Merge forward watermarks as the minimum over its inputs.
//
// A watermark says "no item with an earlier timestamp follows".  When streams
// are merged, the merged stream can promise this only up to the smallest of
// the latest watermarks of its inputs: an input at watermark 100 may be merged
// with another input that is still at 60 and sends items with timestamps 60 to
// 99.  With this option, Merge forwards ordinary items immediately.  A
// watermark of an input is not forwarded; instead Merge sends a new watermark
// whenever the minimum of the latest watermarks of its open inputs advances.
//
//   - mark returns whether an item is a watermark and, if so, its timestamp (of a
//     type K that compare can order).
//   - build returns the watermark item for a timestamp.
//   - compare returns a negative number, zero or a positive number if a is
//     earlier than, equal to or later than b.
//
// Until every open input has delivered a watermark, Merge sends none.  An input
// that has ended no longer holds the minimum back; when all inputs have ended,
// Merge ends.  A watermark of an input that is not later than that input's
// previous one is outdated and ignored, and so is a minimum that is not later
// than the one sent last.  An input that is silent holds back the minimum for
// everybody: give such an input a tick that sends watermarks (see [WithTick]).
//
// The merged items are interleaved, so they are not ordered by their timestamps
// even if every input is; the pipeline designer must order them if a stage
// downstream needs it.  Merge with this option is more expensive than the
// plain Merge, because the watermarks of the inputs share state.  The option
// applies to Merge only, and the item type D must be the item type of the
// merged streams; otherwise Start returns an error that wraps [ErrOptionType].
func WithMergeMin[D, K any](mark func(D) (K, bool), build func(K) D, compare func(a, b K) int) Option {
	spec := mergeMinSpec[D](func(inputs int) mergeMiner[D] {
		m := &minState[D, K]{mark: mark, build: build, compare: compare}
		m.latest = make([]K, inputs)
		m.has = make([]bool, inputs)
		m.open = make([]bool, inputs)
		for i := range m.open {
			m.open[i] = true
		}
		m.nOpen = inputs
		return m
	})
	return func(c *config) { c.mergeMin = spec }
}

// minState is the mergeMiner for items of type D whose watermarks have the
// timestamp type K.  All its fields below mu are protected by mu, which is held
// while a watermark is sent so that watermarks leave Merge in order.
type minState[D, K any] struct {
	mark    func(D) (K, bool)
	build   func(K) D
	compare func(a, b K) int

	mu      sync.Mutex
	latest  []K    // the latest watermark of each input
	has     []bool // whether the input has delivered a watermark
	open    []bool
	nOpen   int
	sent    K // the minimum sent last
	sentAny bool
}

// handle implements mergeMiner.  Ordinary items take no lock; only watermarks
// do.
func (m *minState[D, K]) handle(i int, v D, send func(D) error) error {
	k, ok := m.mark(v)
	if !ok {
		return send(v)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.has[i] && m.compare(k, m.latest[i]) <= 0 {
		return nil // outdated
	}
	m.latest[i], m.has[i] = k, true
	return m.advance(send)
}

// closed implements mergeMiner.  The deferred call in Merge reports every end
// of an input, including an abort, in which case send fails and the error is
// ignored.
func (m *minState[D, K]) closed(i int, send func(D) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.open[i] {
		m.open[i] = false
		m.nOpen--
	}
	return m.advance(send)
}

// advance sends the minimum of the latest watermarks of the open inputs if it is
// new.  The caller holds mu, which also keeps the watermarks in order.
func (m *minState[D, K]) advance(send func(D) error) error {
	if m.nOpen == 0 {
		return nil
	}
	var min K
	first := true
	for i, open := range m.open {
		if !open {
			continue
		}
		if !m.has[i] {
			return nil // this input has no watermark yet
		}
		if first || m.compare(m.latest[i], min) < 0 {
			min, first = m.latest[i], false
		}
	}
	if m.sentAny && m.compare(min, m.sent) <= 0 {
		return nil
	}
	m.sent, m.sentAny = min, true
	return send(m.build(min))
}

// resolveMergeMin returns the mergeMiner of a Merge, or nil, and reports a
// mismatch as a build error.
func resolveMergeMin[T any](p *Pipeline, name string, cfg *config, inputs int) mergeMiner[T] {
	if cfg.mergeMin == nil {
		return nil
	}
	spec, ok := cfg.mergeMin.(mergeMinSpec[T])
	if !ok {
		var want mergeMinSpec[T]
		p.AddBuildError(fmt.Errorf("pipeline: stage %q: %w: WithMergeMin is %T, want %T", name, ErrOptionType, cfg.mergeMin, want))
		return nil
	}
	return spec(inputs)
}
