package pulsarx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

const (
	defaultSendTimeout = 30 * time.Second
	// How much longer to wait for the client to report its own timeout.
	sendGrace = time.Second
)

var errNoAnswer = errors.New("pulsarx: the output was not confirmed in time")

// ProducerOptions describes where outputs are written.
type ProducerOptions struct {
	// Topic must be written in full: see CheckTopic.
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
	// The client sometimes never reports a result, not even a timeout: for
	// example, for messages it was still batching when the topic was terminated.
	// An output without a result after this time counts as failed.
	deadline time.Duration
	// onClosed is called when the client has closed this producer by itself.
	onClosed func(error)

	closing context.Context
	cancel  context.CancelFunc
	// The client panics if a message is sent while it closes, so sending holds
	// a read lock and closing takes the write lock.
	mu     sync.RWMutex
	closed bool
}

// NewProducer creates a producer. It waits until Pulsar has accepted it. A topic
// that is not written in full is refused before anything is sent to Pulsar.
func (c *Client) NewProducer(options ProducerOptions) (*Producer, error) {
	if err := CheckTopic(options.Topic); err != nil {
		return nil, err
	}
	if options.SendTimeout < 0 {
		return nil, errors.New("pulsarx: a producer needs a send timeout, or failures would never be noticed")
	}
	if options.SendTimeout == 0 {
		options.SendTimeout = defaultSendTimeout
	}
	raw, err := c.raw.CreateProducer(pulsar.ProducerOptions{Topic: options.Topic, SendTimeout: options.SendTimeout})
	if err != nil {
		return nil, fmt.Errorf("create producer for %q: %w", options.Topic, err)
	}
	producer := newProducer(raw, c.logger.With("topic", options.Topic), c.metrics.producer(options.Topic),
		options.SendTimeout+sendGrace)
	producer.onClosed = func(cause error) {
		c.closedForGood(fmt.Sprintf("producer of topic %q", options.Topic), cause)
	}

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

func newProducer(raw rawProducer, logger *slog.Logger, metrics producerMetrics, deadline time.Duration) *Producer {
	p := &Producer{raw: raw, logger: logger, metrics: metrics, deadline: deadline, onClosed: func(error) {}}
	p.closing, p.cancel = context.WithCancel(context.Background())
	return p
}

// send calls done exactly once: with the result, or with an error when there is
// none before the deadline.
func (p *Producer) send(ctx context.Context, message *pulsar.ProducerMessage, done func(error)) {
	var once atomic.Bool
	report := func(err error) {
		if once.CompareAndSwap(false, true) {
			if err != nil {
				p.metrics.failed.Inc()
				if closedByClient(err) {
					p.onClosed(err)
				}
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
	timer := time.AfterFunc(p.deadline, func() {
		report(errNoAnswer)
		cancel()
	})
	defer func() {
		// The client can also close a producer by itself, for example when the
		// topic is terminated, and panics if a message is sent at that moment.
		if problem := recover(); problem != nil {
			err, ok := problem.(runtime.Error)
			if !ok || !strings.Contains(err.Error(), "send on closed channel") {
				panic(problem)
			}
			timer.Stop()
			report(pulsar.ErrProducerClosed)
		}
	}()
	p.raw.SendAsync(ctx, message, func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
		timer.Stop()
		report(err)
	})
}

// closedByClient tells whether a producer that returned this error is closed for
// good. The client then never connects it again.
func closedByClient(err error) bool {
	return errors.Is(err, pulsar.ErrProducerClosed) || errors.Is(err, pulsar.ErrTopicTerminated) ||
		errors.Is(err, pulsar.ErrTopicNotfound) || errors.Is(err, pulsar.ErrProducerFenced)
}

// check notices that the client has closed the producer even if nothing is being
// written. The client has no event for it. With a context that has already ended
// it sends nothing, but it still answers first if the producer is closed.
func (p *Producer) check() {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	p.raw.SendAsync(ended, &pulsar.ProducerMessage{}, func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
		if closedByClient(err) {
			p.onClosed(err)
		}
	})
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
// A failed output can bring back more inputs than its own:
//   - With an exclusive or failover subscription, every input that is not
//     acknowledged yet, including those still in progress.
//   - When inputs were published as one batch, the whole batch, with any
//     subscription type. This includes inputs that were already acknowledged or
//     dropped, which are then counted again in the metrics. An input that always
//     fails repeats its whole batch every time.
//
// A program that keeps inputs in memory must therefore expect to receive an
// input again while it still holds it, or after it has finished with it.
//
// Write returns before the outputs are confirmed. It waits only while a
// producer's queue is full, until ctx ends or the send timeout passes, which
// count as a failed output.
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
