//go:build integration

package pulsarx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
	"github.com/AfonsoRibeiro/realtime-observability/internal/pulsartest"
	"github.com/AfonsoRibeiro/realtime-observability/internal/telemetry"
)

// broker is one real Pulsar, shared by all the tests of this package.
var broker *pulsartest.Broker

func TestMain(m *testing.M) { os.Exit(pulsartest.Main(m, &broker)) }

const testSubscription = "example-subscription"

func connect(t *testing.T, settings config.Connection, options Options) *Client {
	t.Helper()
	client, err := Connect(settings, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.raw.Close)
	return client
}

func subscribe(t *testing.T, client *Client, topics ...string) *Consumer {
	t.Helper()
	return subscribeAs(t, client, pulsar.Shared, topics...)
}

func subscribeAs(t *testing.T, client *Client, kind pulsar.SubscriptionType, topics ...string) *Consumer {
	t.Helper()
	consumer, err := client.Subscribe(ConsumerOptions{
		Topics: topics, Subscription: testSubscription, Type: kind,
		InitialPosition: pulsar.SubscriptionPositionEarliest, RedeliveryDelay: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return consumer
}

func produceTo(t *testing.T, client *Client, topic string) *Producer {
	t.Helper()
	producer, err := client.NewProducer(ProducerOptions{Topic: topic, SendTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return producer
}

// publish puts the test's input messages in a topic.
func publish(t *testing.T, client *Client, topic string, payloads ...string) {
	t.Helper()
	producer := produceTo(t, client, topic)
	results := make(chan error, len(payloads))
	for _, payload := range payloads {
		producer.send(t.Context(), &pulsar.ProducerMessage{Payload: []byte(payload)}, func(err error) { results <- err })
	}
	for range payloads {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

// publishEntries puts input messages in a topic either as one batch, which Pulsar
// stores as a single entry, or each on its own.
func publishEntries(t *testing.T, client *Client, topic string, oneBatch bool, payloads ...string) {
	t.Helper()
	producer, err := client.raw.CreateProducer(pulsar.ProducerOptions{
		Topic: topic, DisableBatching: !oneBatch, BatchingMaxPublishDelay: time.Minute, // sent by the flush below
	})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	var mu sync.Mutex
	entries := map[string]bool{}
	for _, payload := range payloads {
		producer.SendAsync(t.Context(), &pulsar.ProducerMessage{Payload: []byte(payload)},
			func(id pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				entries[fmt.Sprint(id.LedgerID(), ":", id.EntryID())] = true
			})
	}
	if err := producer.FlushWithCtx(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := len(payloads)
	if oneBatch {
		want = 1
	}
	mu.Lock()
	defer mu.Unlock()
	if len(entries) != want {
		t.Fatalf("the messages were stored as %d entries, want %d", len(entries), want)
	}
}

func receive(t *testing.T, consumer *Consumer) *Input {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	input, err := consumer.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return input
}

func text(producer *Producer, payload string) Output {
	return Output{Producer: producer, Message: &pulsar.ProducerMessage{Payload: []byte(payload)}}
}

func write(t *testing.T, input *Input, outputs ...Output) {
	t.Helper()
	if err := Write(t.Context(), []*Input{input}, outputs...); err != nil {
		t.Fatal(err)
	}
}

func expectBacklog(t *testing.T, topic string, want int) {
	t.Helper()
	pulsartest.Eventually(t, 10*time.Second, fmt.Sprintf("backlog of %s to be %d", topic, want), func() bool {
		return broker.Backlog(t, topic, testSubscription) == want
	})
}

// names returns topics that only this test uses.
func names(t *testing.T) (input, output string) {
	base := strings.ReplaceAll(strings.ToLower(t.Name()), "/", "-")
	return pulsartest.TopicPrefix + base + "-input", pulsartest.TopicPrefix + base + "-output"
}

func TestIntegrationMessagesOverMutualTLS(t *testing.T) {
	t.Parallel()
	inputTopic, outputTopic := names(t)
	logs := &pulsartest.LogBuffer{}
	options := testOptions(logs)
	settings := broker.Settings(t, broker.Encrypted)
	source := connect(t, settings, options)
	settings.Name = config.Dest
	dest := connect(t, settings, options)

	publish(t, source, inputTopic, "several", "drop", "shared-1", "shared-2")
	consumer := subscribe(t, source, inputTopic)
	results := subscribe(t, dest, outputTopic)
	producer := produceTo(t, dest, outputTopic)

	inputs := map[string]*Input{}
	for range 4 {
		input := receive(t, consumer)
		inputs[string(input.Payload())] = input
	}
	if len(inputs) != 4 {
		t.Fatalf("got %d different inputs", len(inputs))
	}
	if got := broker.Backlog(t, inputTopic, testSubscription); got == 0 {
		t.Error("inputs were acknowledged before being handled")
	}
	write(t, inputs["several"], text(producer, "one"), text(producer, "two"), text(producer, "three"))
	if err := inputs["drop"].Drop(); err != nil {
		t.Fatal(err)
	}
	if err := Write(t.Context(), []*Input{inputs["shared-1"], inputs["shared-2"]}, text(producer, "joined")); err != nil {
		t.Fatal(err)
	}

	got := map[string]bool{}
	for range 4 {
		output := receive(t, results)
		got[string(output.Payload())] = true
		output.Drop()
	}
	for _, want := range []string{"one", "two", "three", "joined"} {
		if !got[want] {
			t.Errorf("output %q is missing", want)
		}
	}
	expectBacklog(t, inputTopic, 0)
	// Both consumers have the same subscription name, so they share metrics.
	if n := testutil.ToFloat64(consumer.metrics.acknowledged); n != 8 {
		t.Errorf("acknowledged %v, want the 4 inputs and the 4 results", n)
	}
	if n := testutil.ToFloat64(consumer.metrics.dropped); n != 5 {
		t.Errorf("dropped %v, want 1 input and the 4 results", n)
	}
	for _, private := range []string{"PRIVATE KEY", "several", "joined"} {
		if strings.Contains(logs.String(), private) {
			t.Errorf("%q appears in the debug logs", private)
		}
	}
}

func TestIntegrationRefusedConnections(t *testing.T) {
	t.Parallel()
	wrongCA := pulsartest.NewAuthority("wrong CA")
	tests := []struct {
		name    string
		change  func(*testing.T, *config.Connection)
		wantLog string
	}{
		{"client without a certificate", func(_ *testing.T, c *config.Connection) {
			// Our own rules refuse this earlier, so they are switched off to
			// see that the server refuses it too.
			c.TLSCertFile, c.TLSKeyFile, c.AllowInsecure = "", "", true
		}, "remote error: tls: "},
		{"client certificate from the wrong CA", func(t *testing.T, c *config.Connection) {
			pulsartest.ReplaceFiles(t, *c, wrongCA.Issue("client"), broker.CA)
		}, "remote error: tls: "},
		{"server certificate from an unknown CA", func(t *testing.T, c *config.Connection) {
			pulsartest.ReplaceFiles(t, *c, broker.CA.Issue("client"), wrongCA)
		}, "certificate signed by unknown authority"},
		{"server with the wrong hostname", func(_ *testing.T, c *config.Connection) {
			c.PulsarURL = "pulsar+ssl://127.0.0.1:" + broker.Encrypted.Port
		}, "cannot validate certificate for 127.0.0.1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			settings, logs := broker.Settings(t, broker.Encrypted), &pulsartest.LogBuffer{}
			tt.change(t, &settings)
			options := testOptions(logs)
			options.OperationTimeout = 2 * time.Second
			client := connect(t, settings, options)
			_, err := client.Subscribe(ConsumerOptions{Topics: []string{pulsartest.TopicPrefix + "refused"}, Subscription: testSubscription})
			if err == nil {
				t.Fatal("the connection was accepted")
			}
			if !strings.Contains(logs.String(), tt.wantLog) {
				t.Errorf("the logs do not explain the refusal with %q:\n%s", tt.wantLog, logs.String())
			}
			if client.Ready() == nil {
				t.Error("ready without a connection")
			}
		})
	}
}

func TestIntegrationInsecureConnections(t *testing.T) {
	t.Parallel()
	for name, settings := range map[string]config.Connection{
		"unencrypted": {Name: config.Source, PulsarURL: "pulsar://localhost:" + broker.Plain.Port},
		"unverified": func() config.Connection {
			settings := broker.Settings(t, broker.Encrypted)
			settings.PulsarURL = "pulsar+ssl://127.0.0.1:" + broker.Encrypted.Port
			return settings
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			topic, _ := names(t)
			options := testOptions(&pulsartest.LogBuffer{})
			options.OperationTimeout = 2 * time.Second
			client, err := Connect(settings, options)
			if err == nil {
				defer client.raw.Close()
				_, err = client.Subscribe(ConsumerOptions{Topics: []string{topic}, Subscription: "refused"})
			}
			if err == nil {
				t.Fatal("accepted by default")
			}

			settings.AllowInsecure = true
			client = connect(t, settings, testOptions(&pulsartest.LogBuffer{}))
			publish(t, client, topic, "hello")
			if input := receive(t, subscribe(t, client, topic)); string(input.Payload()) != "hello" {
				t.Errorf("got %q", input.Payload())
			}
		})
	}
}

func TestIntegrationRenewedCertificate(t *testing.T) {
	t.Parallel()
	topic, _ := names(t)
	settings := broker.Settings(t, broker.Encrypted)
	pulsartest.ReplaceFiles(t, settings, pulsartest.NewAuthority("wrong CA").Issue("client"), broker.CA)
	options := testOptions(&pulsartest.LogBuffer{})
	options.OperationTimeout = 2 * time.Second
	client := connect(t, settings, options)
	if _, err := client.Subscribe(ConsumerOptions{Topics: []string{topic}, Subscription: testSubscription}); err == nil {
		t.Fatal("the first certificate should be refused")
	}
	// The same client connects once the files are replaced.
	pulsartest.ReplaceFiles(t, settings, broker.CA.Issue("client"), broker.CA)
	publish(t, client, topic, "hello")
	if input := receive(t, subscribe(t, client, topic)); string(input.Payload()) != "hello" {
		t.Errorf("got %q", input.Payload())
	}
}

func TestIntegrationFailedOutputIsRedelivered(t *testing.T) {
	t.Parallel()
	inputTopic, outputTopic := names(t)
	logs := &pulsartest.LogBuffer{}
	client := connect(t, broker.Settings(t, broker.Encrypted), testOptions(logs))
	publish(t, client, inputTopic, "hello")
	consumer := subscribe(t, client, inputTopic)
	good := produceTo(t, client, outputTopic)
	bad := produceTo(t, client, outputTopic+"-refused")
	broker.Terminate(t, outputTopic+"-refused")
	// Pulsar's client (v0.21.0) has a data race between closing the producer of a
	// terminated topic and sending to it, which the race detector would report
	// here. TestUnansweredOutputFails and TestProducerClosedByTheClientWhileSending
	// cover what happens to our messages in that moment.
	pulsartest.Eventually(t, 10*time.Second, "the client to notice", func() bool {
		return strings.Contains(logs.String(), "Closing producer")
	})

	first := receive(t, consumer)
	write(t, first, text(good, "one"), text(bad, "two"))
	second := receive(t, consumer)
	if string(second.Payload()) != "hello" || second.RedeliveryCount() == 0 {
		t.Errorf("got %q, delivered again %d times", second.Payload(), second.RedeliveryCount())
	}
	if got := broker.Backlog(t, inputTopic, testSubscription); got != 1 {
		t.Errorf("backlog is %d: the failed input was acknowledged", got)
	}
	if n := testutil.ToFloat64(consumer.metrics.acknowledged); n != 0 {
		t.Errorf("acknowledged %v", n)
	}
	write(t, second, text(good, "one"))
	expectBacklog(t, inputTopic, 0)
}

// The client closes the producer of a terminated topic for good. That must be
// noticed even if nothing is being written.
// The client refuses a whole batch if it is too large. That includes "small", when
// it is in one batch with "huge", and "large", because a batch repeats the
// properties of its first message.
func TestIntegrationTooLargeBatchLosesNothing(t *testing.T) {
	t.Parallel()
	input, output := names(t)
	client := connect(t, broker.Settings(t, broker.Encrypted), testOptions(&pulsartest.LogBuffer{}))
	consumer := subscribe(t, client, input)
	results := subscribe(t, client, output)
	publish(t, client, input, "1")
	producer := produceTo(t, client, output)
	withProperty := func(payload string, size int) Output {
		out := text(producer, payload)
		out.Message.Properties = map[string]string{"example": strings.Repeat("x", size)}
		return out
	}
	huge := withProperty("huge", 6<<20)
	var givenUp atomic.Int32
	huge.TooLarge = func() []Output { givenUp.Add(1); return nil }
	write(t, receive(t, consumer), text(producer, "small"), huge, withProperty("large", 3<<20))
	got := map[string]bool{}
	for range 2 {
		in := receive(t, results)
		got[string(in.Payload())] = true
		if string(in.Payload()) == "large" && len(in.Properties()["example"]) != 3<<20 {
			t.Error("the properties changed")
		}
		if err := in.Drop(); err != nil {
			t.Fatal(err)
		}
	}
	if !got["large"] || !got["small"] {
		t.Errorf("got %v", got)
	}
	expectBacklog(t, input, 0)
	if n := givenUp.Load(); n != 1 {
		t.Errorf("gave up on the huge message %d times", n)
	}
}

func TestIntegrationTerminatedTopicIsNoticedWhenIdle(t *testing.T) {
	t.Parallel()
	_, outputTopic := names(t)
	options := testOptions(&pulsartest.LogBuffer{})
	options.ProbeInterval = 200 * time.Millisecond
	client := connect(t, broker.Settings(t, broker.Encrypted), options)
	produceTo(t, client, outputTopic+"-good")
	produceTo(t, client, outputTopic)
	time.Sleep(3 * options.ProbeInterval) // several checks of open producers
	if err := client.Ready(); err != nil {
		t.Fatalf("not ready before: %v", err)
	}
	broker.Terminate(t, outputTopic)
	select {
	case <-client.Closed():
	case <-time.After(15 * time.Second):
		t.Fatal("not noticed")
	}
	if err := client.Ready(); !errors.Is(err, pulsar.ErrProducerClosed) || !strings.Contains(err.Error(), outputTopic) {
		t.Errorf("got %v", err)
	}
}

func TestIntegrationSeveralTopics(t *testing.T) {
	t.Parallel()
	inputTopic, outputTopic := names(t)
	topics := []string{inputTopic + "-1", inputTopic + "-2"}
	client := connect(t, broker.Settings(t, broker.Encrypted), testOptions(&pulsartest.LogBuffer{}))
	for _, topic := range topics {
		publishEntries(t, client, topic, false, "written "+topic, "failed "+topic)
	}
	given := slices.Clone(topics)
	consumer := subscribe(t, client, given...)
	if !slices.Equal(given, topics) {
		t.Errorf("subscribing changed the list of topics from %q to %q", topics, given)
	}
	good, bad := produceTo(t, client, outputTopic), produceTo(t, client, outputTopic)
	bad.close() // everything written to it fails

	inputs := map[string]*Input{}
	for range 4 {
		input := receive(t, consumer)
		inputs[string(input.Payload())] = input
	}
	for _, topic := range topics {
		if inputs["written "+topic] == nil || inputs["failed "+topic] == nil {
			t.Fatalf("not everything was received from %s", topic)
		}
		write(t, inputs["written "+topic], text(good, "one"))
	}
	for _, topic := range topics {
		expectBacklog(t, topic, 1)
		write(t, inputs["failed "+topic], text(bad, "one"))
	}

	again := map[string]*Input{}
	for range topics {
		input := receive(t, consumer)
		again[string(input.Payload())] = input
	}
	for _, topic := range topics {
		input := again["failed "+topic]
		if input == nil {
			t.Fatalf("the failed input of %s was not delivered again", topic)
		}
		write(t, input, text(good, "one"))
		expectBacklog(t, topic, 0)
	}
}

// One failed output can bring back more inputs than its own. Four inputs are
// received, and one of each is written, dropped, failed and left in progress.
func TestIntegrationWhichInputsAreDeliveredAgain(t *testing.T) {
	t.Parallel()
	all := []string{"written", "dropped", "failed", "in progress"}
	for _, tt := range []struct {
		name     string
		kind     pulsar.SubscriptionType
		oneBatch bool
		want     []string
	}{
		{"shared", pulsar.Shared, false, []string{"failed"}},
		{"key-shared", pulsar.KeyShared, false, []string{"failed"}},
		{"exclusive", pulsar.Exclusive, false, []string{"failed", "in progress"}},
		{"failover", pulsar.Failover, false, []string{"failed", "in progress"}},
		{"shared-batch", pulsar.Shared, true, all},
		{"key-shared-batch", pulsar.KeyShared, true, all},
		{"exclusive-batch", pulsar.Exclusive, true, all},
		{"failover-batch", pulsar.Failover, true, all},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			inputTopic, outputTopic := names(t)
			client := connect(t, broker.Settings(t, broker.Encrypted), testOptions(&pulsartest.LogBuffer{}))
			publishEntries(t, client, inputTopic, tt.oneBatch, all...)
			consumer := subscribeAs(t, client, tt.kind, inputTopic)
			good, bad := produceTo(t, client, outputTopic), produceTo(t, client, outputTopic)
			bad.close() // everything written to it fails

			inputs := map[string]*Input{}
			for range all {
				input := receive(t, consumer)
				inputs[string(input.Payload())] = input
			}
			write(t, inputs["written"], text(good, "one"))
			if err := inputs["dropped"].Drop(); err != nil {
				t.Fatal(err)
			}
			pulsartest.Eventually(t, 10*time.Second, "two acknowledged inputs", func() bool {
				return testutil.ToFloat64(consumer.metrics.acknowledged) == 2
			})
			if !tt.oneBatch {
				// Pulsar knows about both, so they cannot come back by accident.
				expectBacklog(t, inputTopic, 2)
			}
			write(t, inputs["failed"], text(bad, "two"))

			got := map[string]*Input{}
			for range tt.want {
				input := receive(t, consumer)
				got[string(input.Payload())] = input
			}
			for _, name := range tt.want {
				if got[name] == nil {
					t.Errorf("%q was not delivered again", name)
				}
			}
			// Nothing else comes back.
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if extra, err := consumer.Receive(ctx); err == nil {
				t.Errorf("%q was also delivered again", extra.Payload())
			}

			for _, input := range got {
				write(t, input, text(good, "one"))
			}
			if got["in progress"] == nil {
				write(t, inputs["in progress"], text(good, "one"))
			}
			expectBacklog(t, inputTopic, 0)
		})
	}
}

// The connection is lost while a message is in progress, and comes back.
func TestIntegrationOutage(t *testing.T) {
	t.Parallel()
	inputTopic, outputTopic := names(t)
	options := testOptions(&pulsartest.LogBuffer{})
	options.OperationTimeout = 2 * time.Second
	options.ProbeInterval = 200 * time.Millisecond
	registry := telemetry.NewRegistry()
	options.Metrics = NewMetrics(registry)
	client := connect(t, broker.Settings(t, broker.Cuttable), options)

	port, off := 0, false
	server := telemetry.NewServer(&telemetry.Settings{HTTPPort: &port, ProfilingEnabled: &off, ProfilingPort: &port},
		slog.New(slog.DiscardHandler), registry)
	server.AddReadinessCheck("source", client.Ready)
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer server.Shutdown(context.Background())
	_, httpPort, _ := net.SplitHostPort(server.Address())
	get := func(path string) (int, string) {
		response, err := http.Get("http://127.0.0.1:" + httpPort + path)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, _ := io.ReadAll(response.Body)
		return response.StatusCode, string(body)
	}
	status := func(path string) int { code, _ := get(path); return code }

	if got := status("/readyz"); got != 503 {
		t.Errorf("/readyz before connecting: %d", got)
	}
	publish(t, client, inputTopic, "hello")
	consumer := subscribe(t, client, inputTopic)
	producer := produceTo(t, client, outputTopic)
	input := receive(t, consumer)
	if got := status("/readyz"); got != 200 {
		t.Errorf("/readyz while connected: %d", got)
	}

	broker.Cuttable.SetCut(true)
	write(t, input, text(producer, "one"))
	pulsartest.Eventually(t, 15*time.Second, "/readyz to report the outage", func() bool { return status("/readyz") == 503 })
	if got := status("/healthz"); got != 200 {
		t.Errorf("/healthz during the outage: %d", got)
	}
	pulsartest.Eventually(t, 15*time.Second, "the output to fail", func() bool {
		return testutil.ToFloat64(producer.metrics.failed) == 1
	})
	if got := broker.Backlog(t, inputTopic, testSubscription); got != 1 {
		t.Errorf("backlog is %d: the input was lost", got)
	}

	broker.Cuttable.SetCut(false)
	write(t, receive(t, consumer), text(producer, "one"))
	expectBacklog(t, inputTopic, 0)
	pulsartest.Eventually(t, 15*time.Second, "/readyz to recover", func() bool { return status("/readyz") == 200 })
	if _, body := get("/metrics"); !strings.Contains(body, `pipeline_messages_failed_total{topic="`+outputTopic+`"} 1`) {
		t.Error("/metrics does not show the failed output")
	}
}

func TestIntegrationShutdownLosesNothing(t *testing.T) {
	t.Parallel()
	inputTopic, outputTopic := names(t)
	settings := broker.Settings(t, broker.Encrypted)
	setup := connect(t, settings, testOptions(&pulsartest.LogBuffer{}))
	const total = 1000
	payloads := make([]string, total)
	for i := range payloads {
		payloads[i] = fmt.Sprint(i)
	}
	results := subscribe(t, setup, outputTopic)
	publish(t, setup, inputTopic, payloads...)

	// The first program copies messages, never finishes one in ten, and is
	// stopped in the middle of its work.
	first := connect(t, settings, testOptions(&pulsartest.LogBuffer{}))
	consumer, producer := subscribe(t, first, inputTopic), produceTo(t, first, outputTopic)
	var handled atomic.Int64
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			input, err := consumer.Receive(context.Background())
			if err != nil {
				if !errors.Is(err, ErrStopped) {
					t.Error(err)
				}
				return
			}
			if n := handled.Add(1); n%10 != 0 {
				if err := Write(context.Background(), []*Input{input}, text(producer, string(input.Payload()))); err != nil {
					t.Error(err)
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()
	pulsartest.Eventually(t, 10*time.Second, "some messages", func() bool { return handled.Load() > total/4 })
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if err := Shutdown(ctx, testCloseTimeout, first); err == nil || !strings.Contains(err.Error(), "did not finish") {
		t.Errorf("got %v, want the unfinished messages reported", err)
	}
	<-stopped
	if n := handled.Load(); n >= total {
		t.Fatal("the first program was not stopped in the middle")
	}

	// The second program finishes the work.
	second := connect(t, settings, testOptions(&pulsartest.LogBuffer{}))
	consumer, producer = subscribe(t, second, inputTopic), produceTo(t, second, outputTopic)
	go func() {
		for {
			input, err := consumer.Receive(context.Background())
			if err != nil {
				return
			}
			if err := Write(context.Background(), []*Input{input}, text(producer, string(input.Payload()))); err != nil {
				t.Error(err)
			}
		}
	}()
	missing := map[string]bool{}
	for _, payload := range payloads {
		missing[payload] = true
	}
	for len(missing) > 0 {
		output := receive(t, results)
		delete(missing, string(output.Payload()))
		output.Drop()
	}
	expectBacklog(t, inputTopic, 0)
	if err := Shutdown(t.Context(), testCloseTimeout, second); err != nil {
		t.Error(err)
	}
}

func TestIntegrationSubscriptionTypeIsChosenByTheCaller(t *testing.T) {
	t.Parallel()
	topic, _ := names(t)
	client := connect(t, broker.Settings(t, broker.Encrypted), testOptions(&pulsartest.LogBuffer{}))
	attempt := func(name string, kind pulsar.SubscriptionType) error {
		_, err := client.Subscribe(ConsumerOptions{Topics: []string{topic}, Subscription: name, Type: kind})
		return err
	}
	for name, kind := range map[string]pulsar.SubscriptionType{
		"shared": pulsar.Shared, "failover": pulsar.Failover, "key-shared": pulsar.KeyShared,
	} {
		for range 2 {
			if err := attempt(name, kind); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}
	}
	if err := attempt("exclusive", pulsar.Exclusive); err != nil {
		t.Error(err)
	}
	if attempt("exclusive", pulsar.Exclusive) == nil {
		t.Error("a second consumer joined an exclusive subscription")
	}
}
