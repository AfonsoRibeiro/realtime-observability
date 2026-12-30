package pulsarx

import (
	"fmt"
	"slices"
	"strings"
)

// CheckTopic returns an error unless the topic is written in full, with its
// tenant and namespace: persistent://tenant/namespace/topic, or the same with
// non-persistent://. Pulsar would complete a short name by itself, so the name
// in the settings, logs and metrics would not be the one in use.
//
// Subscribe and NewProducer check their topics. A program can also call this
// when it starts, to refuse a wrong setting before connecting.
func CheckTopic(topic string) error {
	scheme, name, _ := strings.Cut(topic, "://")
	parts := strings.Split(name, "/")
	if (scheme != "persistent" && scheme != "non-persistent") || len(parts) != 3 || slices.Contains(parts, "") {
		return fmt.Errorf("pulsarx: topic %q must be written in full, "+
			"like persistent://tenant/namespace/topic or non-persistent://tenant/namespace/topic", topic)
	}
	return nil
}
