package parser

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/AfonsoRibeiro/realtime-observability/internal/jq"
	"github.com/AfonsoRibeiro/realtime-observability/internal/pulsarx"
)

// Never expected in the logs.
const content = "do-not-show-me"

var eventTime = time.UnixMilli(1_700_000_000_123)

type fakeMessage struct {
	pulsar.Message
	payload    string
	properties map[string]string // instead of the usual ones
}

func (m fakeMessage) Payload() []byte      { return []byte(m.payload) }
func (m fakeMessage) Topic() string        { return "persistent://example/tests/input" }
func (m fakeMessage) ID() pulsar.MessageID { return pulsar.NewMessageID(12, 34, -1, -1) }
func (m fakeMessage) Key() string          { return "key-" + content }
func (m fakeMessage) OrderingKey() string  { return "ordering-key" }
func (m fakeMessage) EventTime() time.Time { return eventTime }

func (m fakeMessage) Properties() map[string]string {
	if m.properties != nil {
		return m.properties
	}
	return map[string]string{"origin": content}
}

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// The producers are only compared, never used.
var resultTopic, errorTopic = &pulsarx.Producer{}, &pulsarx.Producer{}

func newTestParser(t *testing.T, errors *pulsarx.Producer, filters ...string) (*Parser, *logBuffer) {
	t.Helper()
	logs := &logBuffer{}
	options := Options{
		Logger:     slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Registerer: prometheus.NewRegistry(), Limits: jq.Limits{Time: 100 * time.Millisecond, Results: 10, Bytes: 5000}, Results: resultTopic, Errors: errors,
	}
	for i, source := range filters {
		filter, err := jq.Compile(string(rune('a'+i)), source)
		if err != nil {
			t.Fatal(err)
		}
		options.Filters = append(options.Filters, filter)
	}
	return New(options), logs
}

// split separates results from error messages.
func split(outputs []pulsarx.Output) (results []string, failed []*pulsar.ProducerMessage) {
	for _, out := range outputs {
		if out.Producer == errorTopic {
			failed = append(failed, out.Message)
		} else {
			results = append(results, string(out.Message.Payload))
		}
	}
	return results, failed
}

func expect(t *testing.T, what string, got prometheus.Collector, want float64) {
	t.Helper()
	if n := testutil.ToFloat64(got); n != want {
		t.Errorf("%s: got %v, want %v", what, n, want)
	}
}

func TestEveryFilterRunsOnEveryMessage(t *testing.T) {
	t.Parallel()
	p, logs := newTestParser(t, errorTopic, `.a = 2`, `.items[]`, `select(.a == 5)`, `.`)
	outputs := p.parse(fakeMessage{payload: `{"a":1,"items":[1,2,3]}`})
	results, failed := split(outputs)
	if got := strings.Join(results, " "); got != `{"a":2,"items":[1,2,3]} 1 2 3 {"a":1,"items":[1,2,3]}` || len(failed) != 0 {
		t.Errorf("got %s and %d failures", got, len(failed))
	}
	for _, out := range outputs {
		m := out.Message
		if m.Key != "key-"+content || m.OrderingKey != "ordering-key" || !m.EventTime.Equal(eventTime) ||
			!maps.Equal(m.Properties, map[string]string{"origin": content}) {
			t.Errorf("the message was not kept: %+v", m)
		}
	}
	expect(t, "results of b", p.metrics.filters["b"].results, 3)
	expect(t, "no output of c", p.metrics.filters["c"].noOutput, 1)
	expect(t, "no output of b", p.metrics.filters["b"].noOutput, 0)
	if logs.String() != "" {
		t.Errorf("logged:\n%s", logs)
	}
}

func TestNoFilterIsInterested(t *testing.T) {
	t.Parallel()
	p, logs := newTestParser(t, errorTopic, `empty`, `select(.a)`)
	if outputs := p.parse(fakeMessage{payload: `{}`}); len(outputs) != 0 {
		t.Errorf("got %d outputs", len(outputs))
	}
	if logs.String() != "" {
		t.Errorf("logged:\n%s", logs)
	}
}

func TestFailuresGoToTheErrorTopic(t *testing.T) {
	t.Parallel()
	payload := `{"text":"` + content + `"}`
	p, logs := newTestParser(t, errorTopic, `1, error(.text)`, `"good"`, `def f: f; f`, `.text | keys`)
	results, failed := split(p.parse(fakeMessage{payload: payload}))
	if len(results) != 1 || results[0] != `"good"` {
		t.Errorf("got results %q", results)
	}
	if len(failed) != 3 {
		t.Fatalf("got %d error messages", len(failed))
	}
	for i, want := range []struct{ filter, reason string }{
		{"a", "error: " + content}, {"c", "longer than 100ms"}, {"d", "keys cannot be applied to"},
	} {
		got := failed[i]
		if string(got.Payload) != payload || got.Key != "key-"+content || !got.EventTime.Equal(eventTime) ||
			got.Properties["origin"] != content || got.Properties[FilterProperty] != want.filter ||
			!strings.Contains(got.Properties[ReasonProperty], want.reason) {
			t.Errorf("got %+v, want %+v", got, want)
		}
	}
	expect(t, "errors of a", p.metrics.filters["a"].errors, 1)
	expect(t, "results of a", p.metrics.filters["a"].results, 0)
	expect(t, "timeouts of c", p.metrics.filters["c"].timeouts, 1)
	expect(t, "errors of c", p.metrics.filters["c"].errors, 0)
	expect(t, "dropped", p.metrics.failuresDropped, 0)
	checkLogs(t, logs, 3)
}

func TestTooManyResultsAreAFailure(t *testing.T) {
	t.Parallel()
	p, logs := newTestParser(t, errorTopic, `repeat("x")`, `"good"`)
	results, failed := split(p.parse(fakeMessage{payload: `{}`}))
	if len(results) != 1 || results[0] != `"good"` {
		t.Errorf("got results %q", results)
	}
	if len(failed) != 1 || !strings.Contains(failed[0].Properties[ReasonProperty], "more than 10 results") {
		t.Errorf("got error messages %+v", failed)
	}
	expect(t, "limits of a", p.metrics.filters["a"].limits, 1)
	expect(t, "errors of a", p.metrics.filters["a"].errors, 0)
	checkLogs(t, logs, 1)
}

func TestTooLargeResultsAreOneFailureOfTheFilter(t *testing.T) {
	t.Parallel()
	for _, errors := range []*pulsarx.Producer{errorTopic, nil} {
		p, logs := newTestParser(t, errors, `1, 2`, `3`)
		outputs := p.parse(fakeMessage{payload: `{}`})
		if len(outputs) != 3 {
			t.Fatalf("got %d outputs", len(outputs))
		}
		_, failed := split(append(outputs[0].TooLarge(), outputs[1].TooLarge()...))
		if errors == nil {
			expect(t, "dropped", p.metrics.failuresDropped, 1)
			if len(failed) != 0 {
				t.Errorf("got %d error messages", len(failed))
			}
		} else if len(failed) != 1 || string(failed[0].Payload) != `{}` || failed[0].Properties[FilterProperty] != "a" ||
			failed[0].Properties[ReasonProperty] != tooLargeReason {
			t.Errorf("got error messages %+v", failed)
		}
		expect(t, "too large of a", p.metrics.filters["a"].tooLarge, 1)
		expect(t, "too large of b", p.metrics.filters["b"].tooLarge, 0)
		checkLogs(t, logs, 1)
	}
}

func TestErrorMessagesThatAreTooLarge(t *testing.T) {
	t.Parallel()
	p, logs := newTestParser(t, errorTopic, `error("example")`)
	first := p.parse(fakeMessage{payload: `{}`, properties: map[string]string{"origin": "example", ReasonProperty: "old"}})
	second := first[0].TooLarge()
	if len(second) != 1 || second[0].Producer != errorTopic || string(second[0].Message.Payload) != `{}` ||
		!maps.Equal(second[0].Message.Properties, map[string]string{"origin": "example", FilterProperty: "a"}) {
		t.Fatalf("got %+v", second)
	}
	expect(t, "dropped", p.metrics.failuresDropped, 0)
	if third := second[0].TooLarge(); len(third) != 0 {
		t.Errorf("got %+v", third)
	}
	expect(t, "dropped", p.metrics.failuresDropped, 1)
	expect(t, "errors of a", p.metrics.filters["a"].errors, 1)
	checkLogs(t, logs, 2)
	if !strings.Contains(logs.String(), "too large for the error topic") {
		t.Errorf("logged:\n%s", logs)
	}
}

func TestInvalidJSON(t *testing.T) {
	t.Parallel()
	payload := `{"text":` + content
	p, logs := newTestParser(t, errorTopic, `.`)
	results, failed := split(p.parse(fakeMessage{payload: payload}))
	if len(results) != 0 || len(failed) != 1 || string(failed[0].Payload) != payload {
		t.Fatalf("got results %q and errors %+v", results, failed)
	}
	if _, found := failed[0].Properties[FilterProperty]; found || !strings.Contains(failed[0].Properties[ReasonProperty], "invalid JSON") {
		t.Errorf("got properties %v", failed[0].Properties)
	}
	expect(t, "invalid", p.metrics.invalid, 1)
	checkLogs(t, logs, 1)
}

// A message read from an error topic already has the properties of its earlier
// failure.
func TestPropertiesOfAnEarlierFailureAreReplaced(t *testing.T) {
	t.Parallel()
	p, _ := newTestParser(t, errorTopic, `error("new")`)
	for _, tt := range []struct{ payload, filter, reason string }{
		{`{}`, "a", "error: new"}, {`{`, "", "invalid JSON"},
	} {
		earlier := map[string]string{"origin": "example", ReasonProperty: "old", FilterProperty: "old"}
		_, failed := split(p.parse(fakeMessage{payload: tt.payload, properties: earlier}))
		if len(failed) != 1 {
			t.Fatalf("%s: got %d error messages", tt.payload, len(failed))
		}
		got := failed[0].Properties
		filter, found := got[FilterProperty]
		if filter != tt.filter || found != (tt.filter != "") || !strings.Contains(got[ReasonProperty], tt.reason) || got["origin"] != "example" {
			t.Errorf("%s: got properties %v", tt.payload, got)
		}
		if earlier[FilterProperty] != "old" {
			t.Error("the properties of the input changed")
		}
	}
}

func TestFailuresAreDroppedWithoutAnErrorTopic(t *testing.T) {
	t.Parallel()
	p, logs := newTestParser(t, nil, `error(.)`, `"good"`)
	if results, _ := split(p.parse(fakeMessage{payload: `"` + content + `"`})); len(results) != 1 {
		t.Errorf("got results %q", results)
	}
	if outputs := p.parse(fakeMessage{payload: content}); len(outputs) != 0 {
		t.Errorf("got %d outputs", len(outputs))
	}
	expect(t, "dropped", p.metrics.failuresDropped, 2)
	checkLogs(t, logs, 2)
}

func TestLongReasonsAreCut(t *testing.T) {
	t.Parallel()
	p, _ := newTestParser(t, errorTopic, `error`)
	_, failed := split(p.parse(fakeMessage{payload: `"` + strings.Repeat("é", maxReasonLength) + `"`}))
	reason := failed[0].Properties[ReasonProperty]
	if len(reason) > maxReasonLength+3 || !utf8.ValidString(reason) || !strings.HasSuffix(reason, "...") {
		t.Errorf("got %d bytes: %s", len(reason), reason)
	}
}

// checkLogs checks that every failure is logged with what is needed to find the
// message, and without any of its content.
func checkLogs(t *testing.T, logs *logBuffer, want int) {
	t.Helper()
	if strings.Contains(logs.String(), content) {
		t.Errorf("message content in the logs:\n%s", logs)
	}
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != want {
		t.Errorf("got %d log lines, want %d:\n%s", len(lines), want, logs)
	}
	for _, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		id, _ := entry["message_id"].(string)
		reason, _ := entry["reason"].(string)
		if entry["source_topic"] != "persistent://example/tests/input" || !strings.HasPrefix(id, "12:34") || reason == "" {
			t.Errorf("incomplete: %s", line)
		}
	}
}

func TestTooManyFailuresToLog(t *testing.T) {
	t.Parallel()
	logs := &logBuffer{}
	limited := newLimitedLog(slog.New(slog.NewJSONHandler(logs, nil)), 3, 200*time.Millisecond)
	for range 10 {
		limited.warn("failure")
	}
	for deadline := time.Now().Add(5 * time.Second); !strings.Contains(logs.String(), `"left_out":7`); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the count is missing:\n%s", logs)
		}
	}
	limited.warn("failure") // a new period
	if got := strings.Count(logs.String(), `"msg":"failure"`); got != 4 {
		t.Errorf("logged %d failures, want 4:\n%s", got, logs)
	}
}
