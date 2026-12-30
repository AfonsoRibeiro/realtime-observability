//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	pulsarlog "github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
	"github.com/AfonsoRibeiro/realtime-observability/internal/jq"
	"github.com/AfonsoRibeiro/realtime-observability/internal/parser"
	"github.com/AfonsoRibeiro/realtime-observability/internal/pulsartest"
	"github.com/AfonsoRibeiro/realtime-observability/internal/pulsarx"
)

const (
	testSubscription = "example-subscription"
	content          = "do-not-show-me" // in messages, never expected in the logs
)

var (
	broker  *pulsartest.Broker
	program string // the parser, built as it is released: without the race detector
)

func TestMain(m *testing.M) {
	os.Exit(func() int {
		dir, err := os.MkdirTemp("", "parser")
		if err != nil {
			panic(err)
		}
		defer os.RemoveAll(dir)
		program = filepath.Join(dir, "parser")
		if out, err := exec.Command("go", "build", "-o", program, ".").CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "build the parser: %v\n%s", err, out)
			return 1
		}
		return pulsartest.Main(m, &broker)
	}())
}

// testPulsar reads and writes the topics of one test.
type testPulsar struct {
	client                pulsar.Client
	command               func(env []string) *exec.Cmd // how to start the parser
	input, output, errors string
}

func newTestPulsar(t *testing.T) *testPulsar {
	t.Helper()
	settings := broker.Settings(t, broker.Encrypted)
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL: settings.PulsarURL, TLSTrustCertsFilePath: settings.TLSCAFile,
		Authentication:    pulsar.NewAuthenticationTLS(settings.TLSCertFile, settings.TLSKeyFile),
		MetricsRegisterer: prometheus.NewRegistry(),
		Logger:            pulsarlog.NewLoggerWithSlog(slog.New(slog.DiscardHandler)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	base := pulsartest.TopicPrefix + "parser-" + strings.ReplaceAll(strings.ToLower(t.Name()), "/", "-")
	command := func(env []string) *exec.Cmd {
		cmd := exec.Command(program)
		cmd.Env = env
		return cmd
	}
	return &testPulsar{client, command, base + "-input", base + "-output", base + "-errors"}
}

func (p *testPulsar) publish(t *testing.T, messages ...*pulsar.ProducerMessage) {
	t.Helper()
	// Not in batches, because Pulsar counts a whole batch as one in the backlog.
	producer, err := p.client.CreateProducer(pulsar.ProducerOptions{Topic: p.input, DisableBatching: true})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	for _, message := range messages {
		producer.SendAsync(t.Context(), message, func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
			if err != nil {
				t.Error(err)
			}
		})
	}
	if err := producer.FlushWithCtx(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func payloads(texts ...string) []*pulsar.ProducerMessage {
	var messages []*pulsar.ProducerMessage
	for _, text := range texts {
		messages = append(messages, &pulsar.ProducerMessage{Payload: []byte(text)})
	}
	return messages
}

func (p *testPulsar) read(t *testing.T, topic string) pulsar.Consumer {
	t.Helper()
	consumer, err := p.client.Subscribe(pulsar.ConsumerOptions{
		Topic: topic, SubscriptionName: "test", SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)
	return consumer
}

func next(t *testing.T, consumer pulsar.Consumer) pulsar.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	message, err := consumer.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return message
}

func (p *testPulsar) expectBacklog(t *testing.T, want int) {
	t.Helper()
	pulsartest.Eventually(t, 15*time.Second, fmt.Sprintf("backlog to be %d", want), func() bool {
		return broker.Backlog(t, p.input, testSubscription) == want
	})
}

// process is the parser running as a separate program.
type process struct {
	cmd    *exec.Cmd
	logs   *pulsartest.LogBuffer
	exited chan struct{}
	url    string
}

func writeFilters(t *testing.T, filters map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, source := range filters {
		pulsartest.WriteFile(t, filepath.Join(dir, name+".jq"), []byte(source))
	}
	return dir
}

// start runs the parser over mTLS and waits until it is ready.
func (p *testPulsar) start(t *testing.T, filters map[string]string, env ...string) *process {
	t.Helper()
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(socket.Addr().String())
	socket.Close()

	settings := []string{
		"FILTERS_DIR=" + writeFilters(t, filters), "SOURCE_TOPICS=" + p.input, "SOURCE_SUBSCRIPTION=" + testSubscription,
		"DEST_TOPIC=" + p.output, "HTTP_PORT=" + port, "LOG_LEVEL=debug",
	}
	for _, name := range []string{"SOURCE", "DEST"} {
		s := broker.Settings(t, broker.Encrypted)
		settings = append(settings, name+"_PULSAR_URL="+s.PulsarURL, name+"_TLS_CERT_FILE="+s.TLSCertFile,
			name+"_TLS_KEY_FILE="+s.TLSKeyFile, name+"_TLS_CA_FILE="+s.TLSCAFile)
	}
	run := &process{
		cmd: p.command(append(settings, env...)), logs: &pulsartest.LogBuffer{},
		exited: make(chan struct{}), url: "http://127.0.0.1:" + port,
	}
	run.cmd.Stdout, run.cmd.Stderr = run.logs, run.logs
	if err := run.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(run.exited)
		run.cmd.Wait()
	}()
	t.Cleanup(func() {
		run.cmd.Process.Kill()
		<-run.exited
		if strings.Contains(run.logs.String(), content) {
			t.Error("message content in the logs")
		}
		if t.Failed() {
			t.Logf("logs of the parser:\n%s", run.logs)
		}
	})
	pulsartest.Eventually(t, 20*time.Second, "the parser to be ready", func() bool {
		response, err := http.Get(run.url + "/readyz")
		if err != nil {
			return false
		}
		response.Body.Close()
		return response.StatusCode == http.StatusOK
	})
	return run
}

func (run *process) waitForExit(t *testing.T, limit time.Duration, wantCode int) {
	t.Helper()
	select {
	case <-run.exited:
	case <-time.After(limit):
		t.Fatalf("still running after %s", limit)
	}
	if got := run.cmd.ProcessState.ExitCode(); got != wantCode {
		t.Errorf("exit code %d, want %d", got, wantCode)
	}
}

func (run *process) stop(t *testing.T) {
	t.Helper()
	if err := run.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	run.waitForExit(t, 28*time.Second, 0)
}

func (run *process) metrics(t *testing.T) string {
	t.Helper()
	response, err := http.Get(run.url + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func TestIntegrationTransform(t *testing.T) {
	t.Parallel()
	p := newTestPulsar(t)
	eventTime := time.UnixMilli(1_700_000_000_123)
	var messages []*pulsar.ProducerMessage
	for _, payload := range []string{
		`{"kind":"loop","text":"` + content + `"}`,
		`{"kind":"bad","text":"` + content + `"}`,
		`{"kind":"ignored"}`,
		`{"kind":` + content,
		`{"kind":"list","id":9007199254740993,"items":["one","two","three"]}`,
	} {
		messages = append(messages, &pulsar.ProducerMessage{
			Payload: []byte(payload), Key: "example-key", EventTime: eventTime, Properties: map[string]string{"origin": "example"},
		})
	}
	p.publish(t, messages...)
	run := p.start(t, map[string]string{
		"items":  `select(.kind == "list") | .items[]`,
		"id":     `select(.kind != "ignored") | {id}`,
		"strict": `if .kind == "bad" then error(.text) elif .kind == "loop" then (def f: f; f) else empty end`,
	}, "ERROR_TOPIC="+p.errors, "FILTER_TIMEOUT=200ms", "WORKERS=1")

	keep := func(m pulsar.Message, properties map[string]string) {
		if m.Key() != "example-key" || !m.EventTime().Equal(eventTime) || !maps.Equal(m.Properties(), properties) {
			t.Errorf("%s: got key %q, event time %s and properties %v", m.Payload(), m.Key(), m.EventTime(), m.Properties())
		}
	}
	results := p.read(t, p.output)
	var got []string
	for range 6 {
		m := next(t, results)
		keep(m, map[string]string{"origin": "example"})
		got = append(got, string(m.Payload()))
	}
	slices.Sort(got)
	if want := []string{`"one"`, `"three"`, `"two"`, `{"id":9007199254740993}`, `{"id":null}`, `{"id":null}`}; !slices.Equal(got, want) {
		t.Errorf("got results %q, want %q", got, want)
	}

	failures := p.read(t, p.errors)
	for i, want := range []struct{ filter, reason string }{
		{"strict", "longer than 200ms"}, {"strict", "error: " + content}, {"", "invalid JSON at byte"},
	} {
		m := next(t, failures)
		original := messages[[]int{0, 1, 3}[i]]
		if string(m.Payload()) != string(original.Payload) {
			t.Errorf("got %s, want the original %s", m.Payload(), original.Payload)
		}
		properties := map[string]string{"origin": "example", parser.ReasonProperty: m.Properties()[parser.ReasonProperty]}
		if want.filter != "" {
			properties[parser.FilterProperty] = want.filter
		}
		keep(m, properties)
		if !strings.Contains(properties[parser.ReasonProperty], want.reason) {
			t.Errorf("got reason %q, want %q", properties[parser.ReasonProperty], want.reason)
		}
	}
	p.expectBacklog(t, 0)

	metrics := run.metrics(t)
	for _, want := range []string{
		`pipeline_messages_received_total{subscription="example-subscription"} 5`,
		`pipeline_messages_acknowledged_total{subscription="example-subscription"} 5`,
		`pipeline_messages_dropped_total{subscription="example-subscription"} 1`,
		`pipeline_messages_redelivered_total{subscription="example-subscription"} 0`,
		`pipeline_messages_in_progress{subscription="example-subscription"} 0`,
		`pipeline_messages_written_total{topic="` + p.output + `"} 6`,
		`pipeline_messages_written_total{topic="` + p.errors + `"} 3`,
		`pipeline_messages_failed_total{topic="` + p.output + `"} 0`,
		`pipeline_parser_filter_results_total{filter="items"} 3`,
		`pipeline_parser_filter_results_total{filter="id"} 3`,
		`pipeline_parser_filter_no_output_total{filter="items"} 3`,
		`pipeline_parser_filter_no_output_total{filter="strict"} 2`,
		`pipeline_parser_filter_failures_total{filter="strict",reason="error"} 1`,
		`pipeline_parser_filter_failures_total{filter="strict",reason="timeout"} 1`,
		`pipeline_parser_filter_failures_total{filter="id",reason="error"} 0`,
		`pipeline_parser_filter_duration_seconds_count{filter="id"} 4`,
		`pipeline_parser_message_duration_seconds_count 5`,
		`pipeline_parser_invalid_messages_total 1`,
		`pipeline_parser_failures_dropped_total 0`,
	} {
		if !strings.Contains(metrics, "\n"+want+"\n") {
			t.Errorf("missing metric %s", want)
		}
	}
	checkMetricsAreDescribed(t, metrics)
	run.stop(t)
}

// checkMetricsAreDescribed checks that each of our metrics has a description and
// is in the documentation, and that the documentation lists nothing else.
func checkMetricsAreDescribed(t *testing.T, metrics string) {
	t.Helper()
	documentation, err := os.ReadFile("../../docs/parser.md")
	if err != nil {
		t.Fatal(err)
	}
	served := map[string]bool{}
	for _, match := range regexp.MustCompile(`(?m)^# TYPE (pipeline_\S+)`).FindAllStringSubmatch(metrics, -1) {
		name := match[1]
		served[name] = true
		if !regexp.MustCompile(`(?m)^# HELP ` + name + ` \S+`).MatchString(metrics) {
			t.Errorf("%s has no description", name)
		}
		if !strings.Contains(string(documentation), "`"+name+"`") {
			t.Errorf("%s is not in docs/parser.md", name)
		}
	}
	for _, name := range regexp.MustCompile(`pipeline_\w+`).FindAllString(string(documentation), -1) {
		if !served[name] {
			t.Errorf("%s is in docs/parser.md but not in /metrics", name)
		}
	}
}

func TestIntegrationFailuresWithoutErrorTopic(t *testing.T) {
	t.Parallel()
	p := newTestPulsar(t)
	p.publish(t, payloads(content, `{"text":"`+content+`"}`, `{"id":1}`)...)
	run := p.start(t, map[string]string{"text": `if .text then error(.text) else . end`, "always": `"always"`})
	results := p.read(t, p.output)
	var got []string
	for range 3 {
		got = append(got, string(next(t, results).Payload()))
	}
	slices.Sort(got)
	if want := []string{`"always"`, `"always"`, `{"id":1}`}; !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
	p.expectBacklog(t, 0)
	if metrics := run.metrics(t); !strings.Contains(metrics, "\npipeline_parser_failures_dropped_total 2\n") {
		t.Error("the dropped failures were not counted")
	}
	dropped := 0
	for line := range strings.Lines(run.logs.String()) {
		var entry map[string]any
		if json.Unmarshal([]byte(line), &entry) == nil && strings.Contains(fmt.Sprint(entry["msg"]), "was dropped") {
			dropped++
			if entry["source_topic"] != p.input || entry["message_id"] == nil || entry["reason"] == nil {
				t.Errorf("incomplete: %s", line)
			}
		}
	}
	if dropped != 2 {
		t.Errorf("logged %d dropped failures, want 2", dropped)
	}
}

const sizeLimit = 5 << 20 // of the broker in the tests, for a message with its properties

// expectMetrics waits, because an input is acknowledged before it is counted.
func (run *process) expectMetrics(t *testing.T, lines ...string) {
	t.Helper()
	for _, line := range lines {
		pulsartest.Eventually(t, 5*time.Second, line, func() bool { return strings.Contains(run.metrics(t), "\n"+line+"\n") })
	}
}

func TestIntegrationTooLargeResults(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name       string
		errorTopic bool
	}{{"with an error topic", true}, {"without", false}} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := newTestPulsar(t)
			// The second result is only too large together with its properties.
			inputs := payloads(`{"size":6000000}`, `{"size":`+strconv.Itoa(sizeLimit-12)+`}`, `{"size":1}`)
			for _, input := range inputs {
				input.Properties = map[string]string{"origin": "example"}
			}
			p.publish(t, inputs...)
			var env []string
			if tt.errorTopic {
				env = []string{"ERROR_TOPIC=" + p.errors}
			}
			run := p.start(t, map[string]string{"big": `"before", "x" * .size, "after"`, "other": `"other"`}, env...)

			results := p.read(t, p.output)
			got := map[string]int{}
			for range 10 {
				got[string(next(t, results).Payload())]++
			}
			if want := map[string]int{`"before"`: 3, `"after"`: 3, `"other"`: 3, `"x"`: 1}; !maps.Equal(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
			dropped := 2
			if tt.errorTopic {
				dropped = 0
				failures := p.read(t, p.errors)
				originals := map[string]bool{string(inputs[0].Payload): true, string(inputs[1].Payload): true}
				for range 2 {
					m := next(t, failures)
					original := originals[string(m.Payload())]
					delete(originals, string(m.Payload()))
					if !original || m.Properties()["origin"] != "example" ||
						m.Properties()[parser.FilterProperty] != "big" || !strings.Contains(m.Properties()[parser.ReasonProperty], "larger than Pulsar accepts") {
						t.Errorf("got %s with %v", m.Payload(), m.Properties())
					}
				}
			}
			p.expectBacklog(t, 0)
			run.expectMetrics(t,
				`pipeline_messages_acknowledged_total{subscription="example-subscription"} 3`,
				`pipeline_messages_redelivered_total{subscription="example-subscription"} 0`,
				`pipeline_parser_filter_failures_total{filter="big",reason="too_large"} 2`,
				fmt.Sprintf(`pipeline_parser_failures_dropped_total %d`, dropped))
			run.stop(t)
		})
	}
}

// The originals fit in Pulsar, but not with everything that is added to them.
func TestIntegrationTooLargeErrorMessages(t *testing.T) {
	t.Parallel()
	p := newTestPulsar(t)
	long := "refuses-" + strings.Repeat("x", 100)
	original := func(kind string, size int) *pulsar.ProducerMessage {
		start := `{"kind":"` + kind + `","text":"`
		return &pulsar.ProducerMessage{
			Payload: []byte(start + strings.Repeat("x", size-len(start)-2) + `"}`), Properties: map[string]string{"origin": "example"},
		}
	}
	noReason, noRoom := original("no reason", sizeLimit-500), original("no room", sizeLimit-120)
	p.publish(t, noReason, noRoom, payloads(`{"kind":"small"}`)[0])
	run := p.start(t, map[string]string{long: `error("example" * 200)`, "kind": ".kind"}, "ERROR_TOPIC="+p.errors)

	failures := p.read(t, p.errors)
	first, second := next(t, failures), next(t, failures) // in any order
	if len(first.Payload()) < len(second.Payload()) {
		first, second = second, first
	}
	if m := first; string(m.Payload()) != string(noReason.Payload) || !maps.Equal(m.Properties(), map[string]string{"origin": "example", parser.FilterProperty: long}) {
		t.Errorf("got %d bytes with %v", len(m.Payload()), m.Properties())
	}
	if m := second; string(m.Payload()) != `{"kind":"small"}` || m.Properties()[parser.ReasonProperty] == "" {
		t.Errorf("got %d bytes with %v", len(m.Payload()), m.Properties())
	}
	results := p.read(t, p.output)
	for range 3 {
		next(t, results)
	}
	p.expectBacklog(t, 0)
	run.expectMetrics(t,
		`pipeline_messages_acknowledged_total{subscription="example-subscription"} 3`,
		`pipeline_messages_redelivered_total{subscription="example-subscription"} 0`,
		`pipeline_messages_written_total{topic="`+p.errors+`"} 2`,
		`pipeline_parser_failures_dropped_total 1`)
	if !strings.Contains(run.logs.String(), "was dropped, because it is too large for the error topic") {
		t.Error("the dropped failure was not logged")
	}
	run.stop(t)
}

func numbers(from, to int) []*pulsar.ProducerMessage {
	var texts []string
	for i := from; i < to; i++ {
		texts = append(texts, strconv.Itoa(i))
	}
	return payloads(texts...)
}

// expectNumbers waits for every number. Some can arrive twice.
func expectNumbers(t *testing.T, consumer pulsar.Consumer, seen map[string]bool, count int) {
	t.Helper()
	for len(seen) < count {
		seen[string(next(t, consumer).Payload())] = true
	}
}

func TestIntegrationStopUnderLoad(t *testing.T) {
	t.Parallel()
	const count = 3000
	p := newTestPulsar(t)
	p.publish(t, numbers(0, count)...)
	slow := map[string]string{"slow": `reduce range(20000) as $i (.; .)`}
	results := p.read(t, p.output)
	seen := map[string]bool{}

	first := p.start(t, slow)
	seen[string(next(t, results).Payload())] = true
	first.stop(t)
	if left := broker.Backlog(t, p.input, testSubscription); left == 0 || left == count {
		t.Errorf("it was not stopped under load: %d messages left", left)
	}
	p.start(t, slow)
	expectNumbers(t, results, seen, count)
	p.expectBacklog(t, 0)
}

func TestIntegrationTerminatedOutput(t *testing.T) {
	t.Parallel()
	const count = 50
	p := newTestPulsar(t)
	run := p.start(t, map[string]string{"same": "."})
	p.publish(t, numbers(0, 1)...)
	seen := map[string]bool{}
	expectNumbers(t, p.read(t, p.output), seen, 1)
	p.expectBacklog(t, 0)

	broker.Terminate(t, p.output)
	p.publish(t, numbers(1, count)...)
	run.waitForExit(t, 45*time.Second, 1)
	for _, want := range []string{"for good, only a restart can recover", "the parser stopped because of a problem", p.output} {
		if !strings.Contains(run.logs.String(), want) {
			t.Errorf("missing in the logs: %s", want)
		}
	}
	if left := broker.Backlog(t, p.input, testSubscription); left != count-1 {
		t.Errorf("%d messages left, want %d", left, count-1)
	}

	p.output += "-new"
	p.start(t, map[string]string{"same": "."})
	expectNumbers(t, p.read(t, p.output), seen, count)
	p.expectBacklog(t, 0)
}

// The connection of the results is cut, so a result fails, and restored. The
// parser runs inside the test, to use a short redelivery delay.
func TestIntegrationFailedResultIsDeliveredAgain(t *testing.T) {
	t.Parallel()
	p := newTestPulsar(t)
	logger := slog.New(slog.DiscardHandler)
	registry := prometheus.NewRegistry()
	options := pulsarx.Options{Logger: logger, Metrics: pulsarx.NewMetrics(registry)}
	connect := func(name string, through *pulsartest.Proxy) *pulsarx.Client {
		settings := broker.Settings(t, through)
		settings.Name = name
		client, err := pulsarx.Connect(settings, options)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	source, dest := connect(config.Source, broker.Encrypted), connect(config.Dest, broker.Cuttable)
	producer, err := dest.NewProducer(pulsarx.ProducerOptions{Topic: p.output, SendTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := source.Subscribe(pulsarx.ConsumerOptions{
		Topics: []string{p.input}, Subscription: testSubscription, Type: pulsar.Shared, RedeliveryDelay: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	filter, err := jq.Compile("same", ".")
	if err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() {
		finished <- parser.New(parser.Options{
			Logger: logger, Registerer: registry, Filters: []*jq.Filter{filter}, Workers: 2,
			Limits: jq.Limits{Time: time.Second, Results: 10, Bytes: 1000},
			Source: consumer, Results: producer,
		}).Run()
	}()

	broker.Cuttable.SetCut(true)
	p.publish(t, payloads("1")...)
	redelivered := func() float64 {
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, family := range families {
			if family.GetName() == "pipeline_messages_redelivered_total" {
				return family.GetMetric()[0].GetCounter().GetValue()
			}
		}
		return 0
	}
	pulsartest.Eventually(t, 15*time.Second, "the input to be delivered again", func() bool { return redelivered() >= 1 })
	if left := broker.Backlog(t, p.input, testSubscription); left != 1 {
		t.Errorf("%d messages left: the input was acknowledged", left)
	}
	broker.Cuttable.SetCut(false)
	if got := string(next(t, p.read(t, p.output)).Payload()); got != "1" {
		t.Errorf("got %s", got)
	}
	p.expectBacklog(t, 0)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := pulsarx.Shutdown(ctx, 10*time.Second, source, dest); err != nil {
		t.Error(err)
	}
	if err := <-finished; err != nil {
		t.Errorf("Run returned %v", err)
	}
}
