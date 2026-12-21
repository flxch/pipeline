package pipeline_test

import (
	"bytes"
	"context"
	"fmt"

	"github.com/flxch/pipeline"
)

// This example sets up a pipeline with a filtering stage:
// source -> filter -> sink.
func Example() {
	inbuf := bytes.NewBufferString("Hello, World!")
	outbuf := bytes.NewBuffer(nil)

	// Channel size 1.  Since the read size is 1, the source reads byte by byte
	// from inbuf.
	p := pipeline.New(pipeline.WithBufferSize(1), pipeline.WithReadSize(1))

	// Source: reads from inbuf and converts each byte to an int.
	chars := pipeline.AddReaderSource(p, "source", inbuf,
		func(in []byte) (int, error) { return int(in[0]), nil })
	// Filter: only forwards upper and lower case letters.
	letters := pipeline.AddFilter(p, "filter", chars,
		func(n int) bool { return n >= 'A' && n <= 'z' })
	// Sink: converts each int to a byte and writes it to outbuf.
	pipeline.AddWriterSink(p, "sink", letters, outbuf,
		func(n int) ([]byte, error) { return []byte{byte(n)}, nil })

	if err := p.Start(context.Background()); err != nil {
		panic(err)
	}
	// The source stops at EOF, so Wait returns once everything has drained.
	if err := p.Wait(); err != nil {
		panic(err)
	}

	fmt.Printf("%s\n", outbuf.Bytes())

	// Output:
	// HelloWorld
}
