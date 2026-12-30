package main

import (
	"strings"
	"testing"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
)

func TestCheckNoLoop(t *testing.T) {
	t.Parallel()
	const (
		url   = "pulsar+ssl://pulsar.example:6651"
		topic = "persistent://example/tests/topic"
		other = "persistent://example/tests/other"
	)
	for _, tt := range []struct {
		name, sourceURL, destURL, source, dest, errors string
		refused                                        string // the setting in the error
	}{
		{"different topics", url, url, topic, other, other, ""},
		{"no error topic", url, url, topic, other, "", ""},
		{"same dest", url, url, topic, topic, "", "DEST_TOPIC"},
		{"same error", url, url, topic, other, topic, "ERROR_TOPIC"},
		{"another Pulsar", url, "pulsar+ssl://other.example:6651", topic, topic, topic, ""},
		{"another port", url, "pulsar+ssl://pulsar.example:7000", topic, topic, "", ""},
		{"address spelled differently", url, "PULSAR+SSL://Pulsar.Example/", topic, topic, "", "DEST_TOPIC"},
		{"one server in common", "pulsar://a:6650,b:6650", "pulsar://c,b", topic, topic, "", "DEST_TOPIC"},
		{"IPv6 without a port", "pulsar://[::1]", "pulsar://[::1]:6650", topic, topic, "", "DEST_TOPIC"},
		{"reads a partition of dest", url, url, topic + "-partition-0", topic, "", "DEST_TOPIC"},
		{"writes to a partition of source", url, url, topic, topic + "-partition-12", "", "DEST_TOPIC"},
		{"same partition", url, url, topic + "-partition-1", topic + "-partition-1", "", "DEST_TOPIC"},
		{"different partitions", url, url, topic + "-partition-1", topic + "-partition-2", "", ""},
		{"only looks like a partition", url, url, topic, topic + "-partition-x", "", ""},
		{"not persistent", url, url, topic, "non-" + topic, "", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := checkNoLoop(&settings{
				source: &config.Connection{PulsarURL: tt.sourceURL}, dest: &config.Connection{PulsarURL: tt.destURL},
				sourceTopics: []string{"persistent://example/tests/first", tt.source}, destTopic: tt.dest, errorTopic: tt.errors,
			})
			if tt.refused == "" {
				if err != nil {
					t.Errorf("refused: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tt.refused) || !strings.Contains(err.Error(), tt.source) {
				t.Errorf("got %v, want an error about %s and %s", err, tt.refused, tt.source)
			}
		})
	}
}
