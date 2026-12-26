package pipeline

import (
	"log/slog"
	"time"
)

// ErrorPolicy decides what happens when processing a single item fails (the
// stage function returns an error or panics, or an item cannot be decoded).
type ErrorPolicy int

const (
	// SkipItem logs the error, counts it, calls the OnError hook, drops the
	// item, and continues.  This is the default.
	SkipItem ErrorPolicy = iota
	// FailFast aborts the whole pipeline on the first error.  Wait returns
	// that error.
	FailFast
)

// ErrorEvent describes a failed item and is passed to the hook installed with
// WithOnError.  Item is nil if the error is not tied to an item (for example,
// a failing read at a source).
type ErrorEvent struct {
	Stage string
	Item  any
	Err   error
}

// config holds the settings of a pipeline or of a single stage.  The pipeline
// has defaults, and the options of a stage override them (see stageConfig).
type config struct {
	logger     *slog.Logger
	bufferSize int
	workers    int
	ordered    bool
	policy     ErrorPolicy
	onError    func(ErrorEvent)
	idleWait   time.Duration
	readSize   int
	tick       *tickSpec
	mergeMin   any // mergeMinSpec[T]
}

// discardLogger is the default logger: it discards everything.
var discardLogger = slog.New(slog.DiscardHandler)

// defaultConfig returns the settings of a pipeline without options.
func defaultConfig() config {
	return config{
		logger:     discardLogger,
		bufferSize: 16,
		workers:    1,
		policy:     SkipItem,
		idleWait:   5 * time.Millisecond,
		readSize:   4096,
	}
}

// normalize replaces invalid values (negative sizes, nil logger) by usable ones.
func (c *config) normalize() {
	if c.logger == nil {
		c.logger = discardLogger
	}
	if c.bufferSize < 0 {
		c.bufferSize = 0
	}
	if c.workers < 1 {
		c.workers = 1
	}
	if c.readSize < 1 {
		c.readSize = 1
	}
	if c.idleWait < 0 {
		c.idleWait = 0
	}
}

// An Option configures a pipeline (passed to New, it sets the defaults for all
// stages) or a single stage (passed to an Add function, it overrides the
// pipeline's default).  Options that do not apply to a kind of stage are
// ignored.
type Option func(*config)

// WithLogger sets the logger.  The default discards all output.  Every log
// record of a stage carries a "stage" attribute.
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }

// WithBufferSize sets the capacity of a stage's output channel.
func WithBufferSize(n int) Option { return func(c *config) { c.bufferSize = n } }

// WithWorkers sets the number of goroutines processing items of a stage in
// parallel.  With more than one worker, output order is not preserved unless
// WithOrdered is also given.  Ignored by sources and writer sinks.
func WithWorkers(n int) Option { return func(c *config) { c.workers = n } }

// WithOrdered makes a stage with several workers emit its outputs in the order
// of its inputs.  A slow item delays the items behind it.
func WithOrdered() Option { return func(c *config) { c.ordered = true } }

// WithErrorPolicy sets how item errors are handled.
func WithErrorPolicy(pol ErrorPolicy) Option { return func(c *config) { c.policy = pol } }

// WithOnError installs a hook that is called for every item error, whatever
// the error policy.  The hook may be called from several goroutines at once.
func WithOnError(fn func(ErrorEvent)) Option { return func(c *config) { c.onError = fn } }

// WithIdleWait sets how long a reader source waits before reading again after
// a read returned no data and no error.
func WithIdleWait(d time.Duration) Option { return func(c *config) { c.idleWait = d } }

// WithReadSize sets the size of the read buffer of AddReaderSource.  Every
// Read call yields at most one item, so this is also the maximum item size.
func WithReadSize(n int) Option { return func(c *config) { c.readSize = n } }
