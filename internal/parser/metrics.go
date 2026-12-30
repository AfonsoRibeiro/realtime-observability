package parser

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/AfonsoRibeiro/realtime-observability/internal/jq"
)

// metrics of the parser. Messages received, written, acknowledged, dropped,
// redelivered and in progress are already counted by the pulsarx package.
type metrics struct {
	duration        prometheus.Histogram
	invalid         prometheus.Counter
	failuresDropped prometheus.Counter
	filters         map[string]filterMetrics
}

type filterMetrics struct {
	results, noOutput, errors, timeouts, limits, tooLarge prometheus.Counter
	duration                                              prometheus.Observer
}

// From 10 microseconds to about 10 seconds.
var durationBuckets = prometheus.ExponentialBuckets(0.00001, 4, 11)

// newMetrics creates the metrics of every filter at once, so they start at zero
// instead of being absent until something happens.
func newMetrics(registerer prometheus.Registerer, filters []*jq.Filter) *metrics {
	counter := func(name, help string, labels ...string) *prometheus.CounterVec {
		vec := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
		registerer.MustRegister(vec)
		return vec
	}
	duration := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "pipeline_parser_message_duration_seconds",
		Help:    "Time to parse one message with every filter, without writing the results.",
		Buckets: durationBuckets,
	})
	filterDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pipeline_parser_filter_duration_seconds",
		Help:    "Time one filter ran on one message.",
		Buckets: durationBuckets,
	}, []string{"filter"})
	registerer.MustRegister(duration, filterDuration)

	results := counter("pipeline_parser_filter_results_total",
		"Results produced by a filter.", "filter")
	noOutput := counter("pipeline_parser_filter_no_output_total",
		"Messages for which a filter produced nothing, because it was not interested in them.", "filter")
	failures := counter("pipeline_parser_filter_failures_total",
		"Messages on which a filter failed, by reason: error, timeout, limit or too_large.", "filter", "reason")
	m := &metrics{
		duration: duration,
		invalid: counter("pipeline_parser_invalid_messages_total",
			"Messages that are not valid JSON.").WithLabelValues(),
		failuresDropped: counter("pipeline_parser_failures_dropped_total",
			"Failures, of a filter or because of invalid JSON, not kept anywhere, because there is no error topic or the message is too large for it.").WithLabelValues(),
		filters: map[string]filterMetrics{},
	}
	for _, filter := range filters {
		m.filters[filter.Name] = filterMetrics{
			results:  results.WithLabelValues(filter.Name),
			noOutput: noOutput.WithLabelValues(filter.Name),
			errors:   failures.WithLabelValues(filter.Name, "error"),
			timeouts: failures.WithLabelValues(filter.Name, "timeout"),
			limits:   failures.WithLabelValues(filter.Name, "limit"),
			tooLarge: failures.WithLabelValues(filter.Name, "too_large"),
			duration: filterDuration.WithLabelValues(filter.Name),
		}
	}
	return m
}
