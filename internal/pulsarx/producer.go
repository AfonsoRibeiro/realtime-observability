package pulsarx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

// ProducerOptions describes where outputs are written.
type ProducerOptions struct {
	Topic string
	// SendTimeout is how long to wait for Pulsar to confirm an output before it
	// counts as failed. Default: 30 seconds.
	SendTimeout time.Duration
}

// rawProducer is the part of pulsar.Producer that is used here.
type rawProducer interface {
	SendAsync(context.Context, *pulsar.ProducerMessage, func(pulsar.MessageID, *pulsar.ProducerMessage, error))
	Close()
}

// Producer writes outputs to a topic, through Write.
type Producer struct {
	raw     rawProducer
	logger  *slog.Logger
	metrics producerMetrics

	closing context.Context
	cancel  context.CancelFunc
	// The client panics if a message is sent while it closes, so sending holds
	// a read lock and closing takes the write lock.
	mu     sync.RWMutex
	closed bool
}

// NewProducer creates a producer. It waits until Pulsar has accepted it.
func (c *Client) NewProducer(options ProducerOptions) (*Producer, error) {
	if options.Topic == "" {
		return nil, errors.New("pulsarx: a producer needs a topic")
	}
	if options.SendTimeout < 0 {
		return nil, errors.New("pulsarx: a producer needs a send timeout, or failures would never be noticed")
	}
	raw, err := c.raw.CreateProducer(pulsar.ProducerOptions{Topic: options.Topic, SendTimeout: options.SendTimeout})
	if err != nil {
		return nil, fmt.Errorf("create producer for %q: %w", options.Topic, err)
	}
	producer := newProducer(raw, c.logger.With("topic", options.Topic), c.metrics.producer(options.Topic))

	c.mu.Lock()
	stopped := c.stopped
	if !stopped {
		c.producers = append(c.producers, producer)
	}
	c.mu.Unlock()
	if stopped {
		raw.Close()
		return nil, ErrStopped
	}
	c.connected(options.Topic)
	return producer, nil
}

func newProducer(raw rawProducer, logger *slog.Logger, metrics producerMetrics) *Producer {
	p := &Producer{raw: raw, logger: logger, metrics: metrics}
	p.closing, p.cancel = context.WithCancel(context.Background())
	return p
}

// send calls done exactly once, unless the producer is closed before Pulsar
// answers, in which case it may never be called.
func (p *Producer) send(ctx context.Context, message *pulsar.ProducerMessage, done func(error)) {
	var once atomic.Bool
	report := func(err error) {
		if once.CompareAndSwap(false, true) {
			if err != nil {
				p.metrics.failed.Inc()
			} else {
				p.metrics.written.Inc()
			}
			done(err)
		}
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		report(ErrStopped)
		return
	}
	// Stop waiting for space in the queue when the producer is closing.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(p.closing, cancel)()
	p.raw.SendAsync(ctx, message, func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) { report(err) })
}

func (p *Producer) close() {
	p.cancel()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	p.raw.Close()
}

// Output is a message to write and where to write it.
type Output struct {
	Producer *Producer
	Message  *pulsar.ProducerMessage
}

// Write sends every output and, once Pulsar has confirmed all of them,
// acknowledges every input. If any output fails, all the inputs are delivered
// again. One input can have many outputs, and many inputs can share them.
//
// Write returns before the outputs are confirmed. It waits only while a
// producer's queue is full, until ctx ends, which counts as a failed output.
//
// An error means that the call itself was wrong or too late: nothing was sent
// and the inputs were not touched. For an input without outputs, use Drop.
func Write(ctx context.Context, inputs []*Input, outputs ...Output) error {
	if len(inputs) == 0 {
		return errors.New("pulsarx: write needs at least one input")
	}
	if len(outputs) == 0 {
		return errors.New("pulsarx: write needs at least one output, use Drop to discard an input")
	}
	for _, out := range outputs {
		if out.Producer == nil || out.Message == nil {
			return errors.New("pulsarx: every output needs a producer and a message")
		}
	}
	if err := claim(inputs); err != nil {
		return err
	}

	// The caller may reuse its slice before the outputs are confirmed.
	inputs = append([]*Input(nil), inputs...)
	var remaining atomic.Int64
	var failed atomic.Bool
	remaining.Store(int64(len(outputs)))
	for _, out := range outputs {
		out.Producer.send(ctx, out.Message, func(err error) {
			if err != nil && !failed.Swap(true) {
				out.Producer.logger.Warn("could not write an output, its inputs will be delivered again",
					"inputs", len(inputs), "error", err)
			}
			if remaining.Add(-1) > 0 {
				return
			}
			for _, in := range inputs {
				in.consumer.finish(in, !failed.Load())
			}
		})
	}
	return nil
}
