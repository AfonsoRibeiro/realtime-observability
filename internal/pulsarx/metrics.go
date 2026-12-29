package pulsarx

import "github.com/prometheus/client_golang/prometheus"

// Metrics counts the messages handled by this package. Create it once per
// program and give it to every connection.
type Metrics struct {
	registerer prometheus.Registerer

	received     *prometheus.CounterVec
	dropped      *prometheus.CounterVec
	acknowledged *prometheus.CounterVec
	redelivered  *prometheus.CounterVec
	inProgress   *prometheus.GaugeVec
	written      *prometheus.CounterVec
	failed       *prometheus.CounterVec
}

// NewMetrics creates the metrics and registers them.
func NewMetrics(registerer prometheus.Registerer) *Metrics {
	counter := func(name, help, label string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, []string{label})
	}
	m := &Metrics{
		registerer: registerer,
		received: counter("pipeline_messages_received_total",
			"Input messages received.", "subscription"),
		dropped: counter("pipeline_messages_dropped_total",
			"Input messages deliberately dropped.", "subscription"),
		acknowledged: counter("pipeline_messages_acknowledged_total",
			"Input messages acknowledged, including the dropped ones.", "subscription"),
		redelivered: counter("pipeline_messages_redelivered_total",
			"Input messages given back to Pulsar to be delivered again, because an output failed.", "subscription"),
		inProgress: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pipeline_messages_in_progress",
			Help: "Input messages received and neither acknowledged nor given back yet.",
		}, []string{"subscription"}),
		written: counter("pipeline_messages_written_total",
			"Output messages confirmed by Pulsar.", "topic"),
		failed: counter("pipeline_messages_failed_total",
			"Output messages that could not be written.", "topic"),
	}
	registerer.MustRegister(m.received, m.dropped, m.acknowledged, m.redelivered, m.inProgress, m.written, m.failed)
	return m
}

type consumerMetrics struct {
	received, dropped, acknowledged, redelivered prometheus.Counter
	inProgress                                   prometheus.Gauge
}

func (m *Metrics) consumer(subscription string) consumerMetrics {
	return consumerMetrics{
		received:     m.received.WithLabelValues(subscription),
		dropped:      m.dropped.WithLabelValues(subscription),
		acknowledged: m.acknowledged.WithLabelValues(subscription),
		redelivered:  m.redelivered.WithLabelValues(subscription),
		inProgress:   m.inProgress.WithLabelValues(subscription),
	}
}

type producerMetrics struct {
	written, failed prometheus.Counter
}

func (m *Metrics) producer(topic string) producerMetrics {
	return producerMetrics{
		written: m.written.WithLabelValues(topic),
		failed:  m.failed.WithLabelValues(topic),
	}
}
