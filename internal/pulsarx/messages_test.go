package pulsarx

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/AfonsoRibeiro/realtime-observability/internal/pulsartest"
)

// testCloseTimeout is long enough never to be reached, unless a test wants it to.
const testCloseTimeout = 10 * time.Second

type fakeMessage struct {
	pulsar.Message
	name string
}

// fakeConsumer records what happened to each message, in order.
type fakeConsumer struct {
	queue   chan pulsar.Message
	ackErr  error
	onClose func()

	mu     sync.Mutex
	events []string
}

func (f *fakeConsumer) record(event string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, event)
}

func (f *fakeConsumer) history() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.events, " ")
}

func (f *fakeConsumer) Receive(ctx context.Context) (pulsar.Message, error) {
	select {
	case message := <-f.queue:
		return message, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeConsumer) Ack(m pulsar.Message) error {
	f.record("ack:" + m.(fakeMessage).name)
	return f.ackErr
}

func (f *fakeConsumer) Nack(m pulsar.Message) { f.record("nack:" + m.(fakeMessage).name) }

func (f *fakeConsumer) Close() {
	f.record("close")
	if f.onClose != nil {
		f.onClose()
	}
}

type sendCallback = func(pulsar.MessageID, *pulsar.ProducerMessage, error)

// fakeProducer keeps the callbacks, so that a test decides when and how each
// output is confirmed.
type fakeProducer struct {
	pending chan sendCallback
	onSend  func(*pulsar.ProducerMessage)
	onClose func()
}

func (f *fakeProducer) SendAsync(ctx context.Context, message *pulsar.ProducerMessage, done sendCallback) {
	if f.onSend != nil {
		f.onSend(message)
	}
	select {
	case f.pending <- done:
	case <-ctx.Done():
		done(nil, nil, ctx.Err())
	}
}

func (f *fakeProducer) Close() {
	if f.onClose != nil {
		f.onClose()
	}
}

func (f *fakeProducer) answer(err error) { (<-f.pending)(nil, nil, err) }

type fixture struct {
	metrics     *Metrics
	client      *Client
	consumer    *Consumer
	producer    *Producer
	rawConsumer *fakeConsumer
	rawProducer *fakeProducer
}

func newFixture() *fixture {
	f := &fixture{
		metrics:     NewMetrics(prometheus.NewRegistry()),
		rawConsumer: &fakeConsumer{queue: make(chan pulsar.Message, 100)},
		rawProducer: &fakeProducer{pending: make(chan sendCallback, 100)},
	}
	logger := slog.New(slog.DiscardHandler)
	f.client = newClient(&fakeClient{}, logger, Options{Metrics: f.metrics})
	f.consumer = newConsumer(f.rawConsumer, logger, f.metrics.consumer("example"))
	f.producer = newProducer(f.rawProducer, logger, f.metrics.producer(exampleTopic), time.Minute)
	f.client.consumers = []*Consumer{f.consumer}
	f.client.producers = []*Producer{f.producer}
	return f
}

func (f *fixture) receive(t *testing.T, name string) *Input {
	t.Helper()
	f.rawConsumer.queue <- fakeMessage{name: name}
	input, err := f.consumer.Receive(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return input
}

func (f *fixture) outputs(count int) []Output {
	outputs := make([]Output, count)
	for i := range outputs {
		outputs[i] = Output{Producer: f.producer, Message: &pulsar.ProducerMessage{}}
	}
	return outputs
}

func (f *fixture) write(t *testing.T, inputs []*Input, outputs int) {
	t.Helper()
	if err := Write(t.Context(), inputs, f.outputs(outputs)...); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) expectHistory(t *testing.T, want string) {
	t.Helper()
	if got := f.rawConsumer.history(); got != want {
		t.Errorf("got history %q, want %q", got, want)
	}
}

func (f *fixture) expectMetrics(t *testing.T, received, written, failed, dropped, acknowledged, redelivered, inProgress float64) {
	t.Helper()
	in, out := f.consumer.metrics, f.producer.metrics
	for _, m := range []struct {
		name  string
		value prometheus.Collector
		want  float64
	}{
		{"received", in.received, received}, {"written", out.written, written}, {"failed", out.failed, failed},
		{"dropped", in.dropped, dropped}, {"acknowledged", in.acknowledged, acknowledged},
		{"redelivered", in.redelivered, redelivered}, {"in progress", in.inProgress, inProgress},
	} {
		if got := testutil.ToFloat64(m.value); got != m.want {
			t.Errorf("metric %s: got %v, want %v", m.name, got, m.want)
		}
	}
}

func TestAcknowledgedOnceAfterTheLastConfirmation(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.write(t, []*Input{f.receive(t, "a")}, 3)
	for range 2 {
		f.rawProducer.answer(nil)
		f.expectHistory(t, "")
	}
	f.expectMetrics(t, 1, 2, 0, 0, 0, 0, 1)
	f.rawProducer.answer(nil)
	f.expectHistory(t, "ack:a")
	f.expectMetrics(t, 1, 3, 0, 0, 1, 0, 0)
}

func TestRepeatedConfirmationCountsOnce(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.write(t, []*Input{f.receive(t, "a")}, 2)
	first := <-f.rawProducer.pending
	first(nil, nil, nil)
	first(nil, nil, nil)
	f.expectHistory(t, "")
	f.rawProducer.answer(nil)
	f.expectHistory(t, "ack:a")
}

func TestAnyFailedOutputMeansRedelivery(t *testing.T) {
	t.Parallel()
	for failing := range 3 {
		f := newFixture()
		f.write(t, []*Input{f.receive(t, "a")}, 3)
		for i := range 3 {
			var err error
			if i == failing {
				err = errors.New("refused")
			}
			f.rawProducer.answer(err)
		}
		f.expectHistory(t, "nack:a")
		f.expectMetrics(t, 1, 2, 1, 0, 0, 1, 0)
	}
}

// The two errors of the client: for the content alone, and for a batch or a
// message together with its properties.
var tooLargeErrors = []error{
	pulsar.ErrMessageTooLarge,
	errors.New("encryptedPayload exceeds MaxMessageSize, size: 11, MaxMessageSize: 10"),
}

func (f *fixture) eventually(t *testing.T, want string) {
	t.Helper()
	pulsartest.Eventually(t, 5*time.Second, want, func() bool { return f.rawConsumer.history() == want })
}

func TestTooLargeInABatchIsSentAlone(t *testing.T) {
	t.Parallel()
	for _, tooLarge := range tooLargeErrors {
		f := newFixture()
		sent := make(chan *pulsar.ProducerMessage, 2)
		f.rawProducer.onSend = func(m *pulsar.ProducerMessage) { sent <- m }
		message := &pulsar.ProducerMessage{Key: "example"}
		if err := Write(t.Context(), []*Input{f.receive(t, "a")}, Output{Producer: f.producer, Message: message}); err != nil {
			t.Fatal(err)
		}
		f.rawProducer.answer(tooLarge)
		f.rawProducer.answer(nil)
		f.eventually(t, "ack:a")
		f.expectMetrics(t, 1, 1, 0, 0, 1, 0, 0)
		if first, second := <-sent, <-sent; first != message || second.DeliverAt.IsZero() || second.Key != "example" || !message.DeliverAt.IsZero() {
			t.Errorf("sent %+v and then %+v", first, second)
		}
	}
}

func TestTooLargeOutputIsReplaced(t *testing.T) {
	t.Parallel()
	for _, tooLarge := range tooLargeErrors {
		for _, tt := range []struct {
			replacements           int
			answer                 error // to every replacement
			want                   string
			written, failed, drops float64
		}{
			{0, nil, "ack:a", 0, 1, 1},
			{2, nil, "ack:a", 2, 1, 0},
			{1, errors.New("refused"), "nack:a", 0, 2, 0},
		} {
			f := newFixture()
			err := Write(t.Context(), []*Input{f.receive(t, "a")}, Output{
				Producer: f.producer, Message: &pulsar.ProducerMessage{},
				TooLarge: func() []Output { return f.outputs(tt.replacements) },
			})
			if err != nil {
				t.Fatal(err)
			}
			f.rawProducer.answer(tooLarge)
			f.rawProducer.answer(tooLarge) // on its own
			for range tt.replacements {
				time.Sleep(10 * time.Millisecond)
				f.expectHistory(t, "") // not before every replacement is confirmed
				f.rawProducer.answer(tt.answer)
			}
			f.eventually(t, tt.want)
			acknowledged := 1.0
			if tt.answer != nil {
				acknowledged = 0
			}
			pulsartest.Eventually(t, 5*time.Second, "the input to be finished", func() bool {
				return testutil.ToFloat64(f.consumer.metrics.inProgress) == 0
			})
			f.expectMetrics(t, 1, tt.written, tt.failed, tt.drops, acknowledged, 1-acknowledged, 0)
		}
	}
}

func TestTooLargeWithoutAReplacementMeansRedelivery(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.write(t, []*Input{f.receive(t, "a")}, 1)
	f.rawProducer.answer(pulsar.ErrMessageTooLarge)
	f.rawProducer.answer(pulsar.ErrMessageTooLarge)
	f.eventually(t, "nack:a")
}

func TestReplacingOneOutputDoesNotHideAnotherFailure(t *testing.T) {
	t.Parallel()
	f := newFixture()
	outputs := f.outputs(2)
	outputs[1].TooLarge = func() []Output { return nil }
	if err := Write(t.Context(), []*Input{f.receive(t, "a")}, outputs...); err != nil {
		t.Fatal(err)
	}
	f.rawProducer.answer(errors.New("refused"))
	f.rawProducer.answer(pulsar.ErrMessageTooLarge)
	f.rawProducer.answer(pulsar.ErrMessageTooLarge)
	f.eventually(t, "nack:a")
}

func TestSharedOutput(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		err  error
		want string
	}{{nil, "ack:a ack:b ack:c"}, {errors.New("refused"), "nack:a nack:b nack:c"}} {
		f := newFixture()
		inputs := []*Input{f.receive(t, "a"), f.receive(t, "b"), f.receive(t, "c")}
		f.write(t, inputs, 1)
		clear(inputs) // the caller may reuse its slice
		f.expectHistory(t, "")
		f.rawProducer.answer(tt.err)
		f.expectHistory(t, tt.want)
	}
}

func TestDrop(t *testing.T) {
	t.Parallel()
	f := newFixture()
	if err := f.receive(t, "a").Drop(); err != nil {
		t.Fatal(err)
	}
	f.expectHistory(t, "ack:a")
	f.expectMetrics(t, 1, 0, 0, 1, 1, 0, 0)
}

func TestWriteRefusesMistakes(t *testing.T) {
	t.Parallel()
	f := newFixture()
	a, b := f.receive(t, "a"), f.receive(t, "b")
	for name, err := range map[string]error{
		"no inputs":        Write(t.Context(), nil, f.outputs(1)...),
		"no outputs":       Write(t.Context(), []*Input{a}),
		"no message":       Write(t.Context(), []*Input{a}, Output{Producer: f.producer}),
		"no producer":      Write(t.Context(), []*Input{a}, Output{Message: &pulsar.ProducerMessage{}}),
		"same input twice": Write(t.Context(), []*Input{a, a}, f.outputs(1)...),
	} {
		if err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	if err := b.Drop(); err != nil {
		t.Fatal(err)
	}
	if err := Write(t.Context(), []*Input{a, b}, f.outputs(1)...); !errors.Is(err, ErrAlreadyUsed) {
		t.Errorf("got %v", err)
	}
	if err := b.Drop(); !errors.Is(err, ErrAlreadyUsed) {
		t.Errorf("got %v", err)
	}
	if len(f.rawProducer.pending) != 0 {
		t.Error("something was sent")
	}
	// The refused calls did not use up the first input.
	f.write(t, []*Input{a}, 1)
	f.rawProducer.answer(nil)
	f.expectHistory(t, "ack:b ack:a")
}

func TestFailedAcknowledgementIsNotCounted(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.rawConsumer.ackErr = errors.New("connection lost")
	f.write(t, []*Input{f.receive(t, "a")}, 1)
	f.rawProducer.answer(nil)
	f.expectMetrics(t, 1, 1, 0, 0, 0, 0, 0)
}

func TestFullQueueStopsWaitingWithTheContext(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.rawProducer.pending = make(chan sendCallback) // always full
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := Write(ctx, []*Input{f.receive(t, "a")}, f.outputs(1)...); err != nil {
		t.Fatal(err)
	}
	f.expectHistory(t, "nack:a")
}

func TestUnansweredOutputFails(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.producer.deadline = 20 * time.Millisecond
	f.write(t, []*Input{f.receive(t, "a")}, 1)
	pulsartest.Eventually(t, time.Second, "the redelivery", func() bool { return f.rawConsumer.history() == "nack:a" })
	f.rawProducer.answer(nil) // too late to count
	f.expectHistory(t, "nack:a")
	f.expectMetrics(t, 1, 0, 1, 0, 0, 1, 0)

	// The deadline also ends the wait for a queue that stays full.
	f.rawProducer.pending = make(chan sendCallback)
	f.write(t, []*Input{f.receive(t, "b")}, 1)
	f.expectHistory(t, "nack:a nack:b")
}

type closedProducer struct{ fakeProducer }

func (*closedProducer) SendAsync(context.Context, *pulsar.ProducerMessage, sendCallback) {
	closed := make(chan int)
	close(closed)
	closed <- 1
}

func TestProducerClosedByTheClientWhileSending(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.producer.raw = &closedProducer{}
	f.write(t, []*Input{f.receive(t, "a")}, 1)
	f.expectHistory(t, "nack:a")
	f.expectMetrics(t, 1, 0, 1, 0, 0, 1, 0)
}

func TestShutdownWaitsForMessagesInProgress(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.rawProducer.onClose = func() { f.rawConsumer.record("close-producer") }
	f.write(t, []*Input{f.receive(t, "a")}, 1)
	held := f.receive(t, "b")

	result := make(chan error, 1)
	go func() { result <- Shutdown(t.Context(), testCloseTimeout, f.client) }()
	if _, err := f.consumer.Receive(t.Context()); !errors.Is(err, ErrStopped) {
		t.Errorf("receiving during shutdown: %v", err)
	}
	f.rawProducer.answer(nil)
	select {
	case <-result:
		t.Fatal("did not wait for the second message")
	case <-time.After(50 * time.Millisecond):
	}
	f.write(t, []*Input{held}, 1) // still allowed to finish
	f.rawProducer.answer(nil)
	if err := <-result; err != nil {
		t.Error(err)
	}
	f.expectHistory(t, "ack:a ack:b close close-producer")
}

func TestShutdownGivesUpInTime(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.write(t, []*Input{f.receive(t, "a")}, 1)
	held := f.receive(t, "b")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	err := Shutdown(ctx, testCloseTimeout, f.client)
	if err == nil || !strings.Contains(err.Error(), "2 messages did not finish") {
		t.Errorf("got %v", err)
	}
	// Too late: nothing may be acknowledged any more.
	f.rawProducer.answer(nil)
	if err := held.Drop(); !errors.Is(err, ErrStopped) {
		t.Errorf("got %v", err)
	}
	if err := Write(t.Context(), []*Input{held}, f.outputs(1)...); !errors.Is(err, ErrStopped) {
		t.Errorf("got %v", err)
	}
	f.expectHistory(t, "close")
}

func TestShutdownReleasesABlockedWrite(t *testing.T) {
	t.Parallel()
	f := newFixture()
	f.rawProducer.pending = make(chan sendCallback) // always full
	input := f.receive(t, "a")
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		Write(context.Background(), []*Input{input}, f.outputs(1)...)
	}()
	pulsartest.Eventually(t, time.Second, "the write to start", input.used.Load)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- Shutdown(ctx, testCloseTimeout, f.client) }()
	// Much less than the closing limit and the deadline of the output, which
	// would both end the wait too.
	limit := time.After(time.Second)
	select {
	case <-returned:
	case <-limit:
		t.Fatal("the write was not released")
	}
	select {
	case err := <-result:
		if err == nil || err.Error() != "pulsarx: 1 messages did not finish in time and will be delivered again" {
			t.Errorf("got %v, want only the unfinished message", err)
		}
	case <-limit:
		t.Fatal("the shutdown did not finish")
	}
	f.expectHistory(t, "close") // the input stays unacknowledged
}

// The consumers are closed first, and closing them blocks when Pulsar does not
// answer. A blocked Write must not have to wait for that.
func TestShutdownReleasesABlockedWriteWhenClosingAConsumerBlocks(t *testing.T) {
	t.Parallel()
	f := newFixture()
	release := make(chan struct{})
	defer close(release)
	f.rawConsumer.onClose = func() { <-release }
	f.rawProducer.pending = make(chan sendCallback) // always full
	input := f.receive(t, "a")
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		Write(context.Background(), []*Input{input}, f.outputs(1)...)
	}()
	pulsartest.Eventually(t, time.Second, "the write to start", input.used.Load)

	const messages, closing = 100 * time.Millisecond, 2 * time.Second
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), messages)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- Shutdown(ctx, closing, f.client) }()
	select {
	case <-returned:
		if took := time.Since(start); took < messages {
			t.Errorf("the write was released after %v, before its time to finish ended", took)
		}
	case <-time.After(messages + time.Second): // well before the closing limit
		t.Fatal("the write was not released while closing the consumer blocked")
	}
	err := <-result
	for _, want := range []string{"1 messages did not finish", "did not answer"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v, want %q", err, want)
		}
	}
	if took := time.Since(start); took < messages+closing || took > messages+closing+time.Second {
		t.Errorf("took %v, want about %v", took, messages+closing)
	}
	f.expectHistory(t, "close") // the input stays unacknowledged
}

// Closing has its own limit, which is added to the one for the messages.
func TestShutdownDoesNotHangWhenClosingBlocks(t *testing.T) {
	t.Parallel()
	f := newFixture()
	release := make(chan struct{})
	defer close(release)
	f.rawProducer.onClose = func() { <-release }
	f.receive(t, "a") // never finished
	const messages, closing = 50 * time.Millisecond, 100 * time.Millisecond
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), messages)
	defer cancel()
	err := Shutdown(ctx, closing, f.client)
	took := time.Since(start)
	for _, want := range []string{"1 messages did not finish", "did not answer"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v, want %q", err, want)
		}
	}
	if took < messages+closing || took > messages+closing+time.Second {
		t.Errorf("took %v, want about %v", took, messages+closing)
	}
}

// TestNothingIsLostUnderLoad stops while many goroutines work, with some
// outputs failing. Every input must be acknowledged, given back or untouched.
func TestNothingIsLostUnderLoad(t *testing.T) {
	t.Parallel()
	f := newFixture()
	const total = 2000
	f.rawConsumer.queue = make(chan pulsar.Message, total)
	for range total {
		f.rawConsumer.queue <- fakeMessage{name: "m"}
	}
	stopAnswers := make(chan struct{})
	var answers, workers sync.WaitGroup
	answers.Go(func() {
		for i := 0; ; i++ {
			select {
			case done := <-f.rawProducer.pending:
				var err error
				if i%7 == 0 {
					err = errors.New("refused")
				}
				done(nil, nil, err)
			case <-stopAnswers:
				return
			}
		}
	})
	for worker := range 8 {
		workers.Go(func() {
			for i := 0; ; i++ {
				input, err := f.consumer.Receive(context.Background())
				if err != nil {
					return
				}
				if i%5 == 0 {
					err = input.Drop()
				} else {
					err = Write(context.Background(), []*Input{input}, f.outputs(1+worker%3)...)
				}
				if err != nil {
					t.Error(err)
				}
			}
		})
	}
	pulsartest.Eventually(t, 5*time.Second, "some messages", func() bool { return len(f.rawConsumer.queue) < total/2 })
	if err := Shutdown(t.Context(), testCloseTimeout, f.client); err != nil {
		t.Error(err)
	}
	workers.Wait()
	close(stopAnswers)
	answers.Wait()

	in := f.consumer.metrics
	received := testutil.ToFloat64(in.received)
	settled := testutil.ToFloat64(in.acknowledged) + testutil.ToFloat64(in.redelivered)
	if received == 0 || received != settled || testutil.ToFloat64(in.inProgress) != 0 {
		t.Errorf("received %v, settled %v, in progress %v", received, settled, testutil.ToFloat64(in.inProgress))
	}
	if !strings.HasSuffix(f.rawConsumer.history(), "close") {
		t.Error("something happened after closing the consumer")
	}
}
