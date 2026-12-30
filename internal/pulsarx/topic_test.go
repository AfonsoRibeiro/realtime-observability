package pulsarx

import (
	"strings"
	"testing"
)

// exampleTopic is for tests in which the name of the topic does not matter.
const exampleTopic = "persistent://example-tenant/example-namespace/example-topic"

func TestCheckTopic(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, topic string
		accepted    bool
	}{
		{"persistent", "persistent://tenant/namespace/topic", true},
		{"non-persistent", "non-persistent://tenant/namespace/topic", true},
		{"one partition", "persistent://tenant/namespace/topic-partition-0", true},
		{"empty text", "", false},
		{"short name", "topic", false},
		{"without scheme", "tenant/namespace/topic", false},
		{"empty scheme", "://tenant/namespace/topic", false},
		{"unknown scheme", "pulsar://tenant/namespace/topic", false},
		{"scheme only", "persistent://", false},
		{"scheme and short name", "persistent://topic", false},
		{"missing part", "persistent://tenant/topic", false},
		{"empty tenant", "persistent:///namespace/topic", false},
		{"empty namespace", "persistent://tenant//topic", false},
		{"empty topic", "persistent://tenant/namespace/", false},
		{"extra part", "persistent://tenant/cluster/namespace/topic", false},
		{"extra slash", "persistent://tenant/namespace/topic/", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := CheckTopic(tt.topic)
			if tt.accepted {
				if err != nil {
					t.Errorf("refused: %v", err)
				}
				return
			}
			expectTopicRefused(t, err, tt.topic)
		})
	}
}

// expectTopicRefused checks that the error names the topic and the right form.
func expectTopicRefused(t *testing.T, err error, topic string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%q was accepted", topic)
	}
	for _, want := range []string{`"` + topic + `"`, "persistent://tenant/namespace/topic"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error does not contain %s: %v", want, err)
		}
	}
}

func TestShortTopicsNeverReachTheClient(t *testing.T) {
	t.Parallel()
	const short = "short-topic"
	for _, topics := range [][]string{{short}, {short, exampleTopic}, {exampleTopic, short}} {
		client, raw := newFakeClient()
		_, err := client.Subscribe(ConsumerOptions{Topics: topics, Subscription: "example"})
		expectTopicRefused(t, err, short)
		if raw.calls != 0 {
			t.Errorf("the client was asked to subscribe to %q", topics)
		}
	}
	client, raw := newFakeClient()
	_, err := client.NewProducer(ProducerOptions{Topic: short})
	expectTopicRefused(t, err, short)
	if raw.calls != 0 {
		t.Error("the client was asked for a producer")
	}
}
