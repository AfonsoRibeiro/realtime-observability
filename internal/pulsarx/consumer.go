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

// ErrAlreadyUsed is returned when an Input was already written or dropped.
var ErrAlreadyUsed = errors.New("pulsarx: input was already written or dropped")

// ConsumerOptions describes a subscription.
type ConsumerOptions struct {
	// Topics must be written in full: see CheckTopic.
	Topics       []string
	Subscription string
	// Type is chosen by each program. The zero value is pulsar.Exclusive.
	//
	// It also decides what is delivered again after an output failed. With
	// pulsar.Exclusive and pulsar.Failover it is every input that is not
	// acknowledged yet, including those still in progress. With pulsar.Shared and
	// pulsar.KeyShared it is only the inputs of that output. With any type, inputs
	// published as one batch come back together, even those already acknowledged
	// or dropped.
	Type pulsar.SubscriptionType
	// InitialPosition is only used when the subscription does not exist yet.
	// The zero value starts with the messages that arrive from then on.
	InitialPosition pulsar.SubscriptionInitialPosition
	// RedeliveryDelay is how long Pulsar waits before delivering an input again
	// after an output failed. Default: 1 minute.
	RedeliveryDelay time.Duration
}

// rawConsumer is the part of pulsar.Consumer that is used here.
type rawConsumer interface {
	Receive(context.Context) (pulsar.Message, error)
	Ack(pulsar.Message) error
	Nack(pulsar.Message)
	Close()
}

// Consumer receives inputs from a subscription.
type Consumer struct {
	raw     rawConsumer
	logger  *slog.Logger
	metrics consumerMetrics

	stopping context.Context // ends when no more inputs should be received
	stop     context.CancelFunc

	mu         sync.Mutex
	inProgress int
	abandoned  bool          // the inputs still in progress were given up
	idle       chan struct{} // set while waiting for the inputs in progress
}

// Subscribe creates a consumer. It waits until Pulsar has accepted it. A topic
// that is not written in full is refused before anything is sent to Pulsar.
func (c *Client) Subscribe(options ConsumerOptions) (*Consumer, error) {
	if len(options.Topics) == 0 || options.Subscription == "" {
		return nil, errors.New("pulsarx: a consumer needs a topic and a subscription name")
	}
	for _, topic := range options.Topics {
		if err := CheckTopic(topic); err != nil {
			return nil, err
		}
	}
	rawOptions := pulsar.ConsumerOptions{
		SubscriptionName:            options.Subscription,
		Type:                        options.Type,
		SubscriptionInitialPosition: options.InitialPosition,
		NackRedeliveryDelay:         options.RedeliveryDelay,
		Interceptors: pulsar.ConsumerInterceptors{closeListener{func(cause error) {
			c.closedForGood(fmt.Sprintf("consumer of subscription %q", options.Subscription), cause)
		}}},
	}
	if len(options.Topics) == 1 {
		rawOptions.Topic = options.Topics[0]
	} else {
		// The client writes the full names into this slice. They already are, so
		// the caller's list does not change.
		rawOptions.Topics = options.Topics
	}
	raw, err := c.raw.Subscribe(rawOptions)
	if err != nil {
		return nil, fmt.Errorf("subscribe %q to %q: %w", options.Subscription, options.Topics, err)
	}
	consumer := newConsumer(raw, c.logger.With("subscription", options.Subscription),
		c.metrics.consumer(options.Subscription))

	c.mu.Lock()
	stopped := c.stopped
	if !stopped {
		c.consumers = append(c.consumers, consumer)
	}
	c.mu.Unlock()
	if stopped {
		raw.Close()
		return nil, ErrStopped
	}
	c.connected(options.Topics[0])
	return consumer, nil
}

// closeListener is told by the client when it closes a consumer by itself. With
// several topics this also happens when only one of them is closed.
type closeListener struct{ onClosed func(error) }

func (l closeListener) OnConsumerClose(_ pulsar.Consumer, cause error) {
	if cause != nil { // nil when this program closed it
		l.onClosed(cause)
	}
}

func (closeListener) BeforeConsume(pulsar.ConsumerMessage)                   {}
func (closeListener) OnAcknowledge(pulsar.Consumer, pulsar.MessageID)        {}
func (closeListener) OnNegativeAcksSend(pulsar.Consumer, []pulsar.MessageID) {}

func newConsumer(raw rawConsumer, logger *slog.Logger, metrics consumerMetrics) *Consumer {
	c := &Consumer{raw: raw, logger: logger, metrics: metrics}
	c.stopping, c.stop = context.WithCancel(context.Background())
	return c
}

// Input is a received message. It must be given to Write or Drop, exactly once.
// If the program cannot do either, the input stays unacknowledged and Pulsar
// delivers it again after the program stops.
type Input struct {
	pulsar.Message
	consumer *Consumer
	used     atomic.Bool
}

// Receive waits for the next input. After Shutdown it returns ErrStopped.
func (c *Consumer) Receive(ctx context.Context) (*Input, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(c.stopping, cancel)()

	message, err := c.raw.Receive(ctx)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping.Err() != nil {
		// A message received at this very moment stays unacknowledged.
		return nil, ErrStopped
	}
	if err != nil {
		return nil, fmt.Errorf("receive: %w", err)
	}
	c.inProgress++
	c.metrics.received.Inc()
	c.metrics.inProgress.Inc()
	return &Input{Message: message, consumer: c}, nil
}

// Drop discards the input on purpose: it is acknowledged without any output.
func (in *Input) Drop() error {
	if err := claim([]*Input{in}); err != nil {
		return err
	}
	in.consumer.metrics.dropped.Inc()
	in.consumer.finish(in, true)
	return nil
}

// claim reserves all the inputs for one Write or Drop, or none of them.
func claim(inputs []*Input) error {
	for i, in := range inputs {
		err := in.consumer.checkOpen()
		if err == nil && !in.used.CompareAndSwap(false, true) {
			err = ErrAlreadyUsed
		}
		if err != nil {
			for _, claimed := range inputs[:i] {
				claimed.used.Store(false)
			}
			return err
		}
	}
	return nil
}

func (c *Consumer) checkOpen() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.abandoned {
		return ErrStopped
	}
	return nil
}

// finish acknowledges a claimed input, or asks for it to be delivered again.
func (c *Consumer) finish(in *Input, success bool) {
	if c.checkOpen() != nil {
		return // too late: it was given up and stays unacknowledged
	}
	if !success {
		c.raw.Nack(in.Message)
		c.metrics.redelivered.Inc()
	} else if err := c.raw.Ack(in.Message); err != nil {
		c.logger.Warn("could not acknowledge a message, it will be delivered again", "error", err)
	} else {
		c.metrics.acknowledged.Inc()
	}

	// Only now, so that Shutdown does not close the consumer too early.
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inProgress--
	c.metrics.inProgress.Dec()
	if c.inProgress == 0 && c.idle != nil {
		close(c.idle)
		c.idle = nil
	}
}

// drain waits for the inputs in progress until the context ends, then gives up
// on the rest. It returns how many were given up.
func (c *Consumer) drain(ctx context.Context) int {
	c.mu.Lock()
	if c.inProgress == 0 {
		c.mu.Unlock()
		return 0
	}
	idle := make(chan struct{})
	c.idle = idle
	c.mu.Unlock()

	select {
	case <-idle:
	case <-ctx.Done():
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.idle = nil
	c.abandoned = c.inProgress > 0
	return c.inProgress
}
