// Package parser transforms JSON messages with jq filters. Every filter runs on
// every message, and each result is written as its own message.
package parser

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/AfonsoRibeiro/realtime-observability/internal/jq"
	"github.com/AfonsoRibeiro/realtime-observability/internal/pulsarx"
)

// Properties added to a message in the error topic.
const (
	ReasonProperty = "parser-error-reason"
	FilterProperty = "parser-error-filter" // missing when the message is not valid JSON
)

const tooLargeReason = "a result is larger than Pulsar accepts"

// maxReasonLength keeps the reason small: a filter can fail with a whole message
// as its error, and Pulsar limits the size of the properties.
const maxReasonLength = 1000

// Options of a parser.
type Options struct {
	Logger     *slog.Logger
	Registerer prometheus.Registerer

	Filters []*jq.Filter
	Limits  jq.Limits // for one filter on one message
	Workers int       // messages parsed at the same time

	Source  *pulsarx.Consumer
	Results *pulsarx.Producer
	Errors  *pulsarx.Producer // nil when there is no error topic
}

// Parser reads messages, runs the filters and writes the results.
type Parser struct {
	options  Options
	metrics  *metrics
	failures *limitedLog
}

// New creates a parser and registers its metrics.
func New(options Options) *Parser {
	return &Parser{
		options:  options,
		metrics:  newMetrics(options.Registerer, options.Filters),
		failures: newLimitedLog(options.Logger, maxFailureLogs, failureLogPeriod),
	}
}

// Run parses messages until the source is stopped with pulsarx.Shutdown, which
// is not an error, or until receiving fails.
func (p *Parser) Run() error {
	defer p.failures.flush()
	errs := make(chan error, p.options.Workers)
	var workers sync.WaitGroup
	for range p.options.Workers {
		workers.Go(func() { errs <- p.work() })
	}
	workers.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) work() error {
	for {
		input, err := p.options.Source.Receive(context.Background())
		if err == nil {
			err = p.handle(input)
		}
		if errors.Is(err, pulsarx.ErrStopped) {
			return nil // an input that was not finished is delivered again
		}
		if err != nil {
			return err
		}
	}
}

// handle gives an input to Write, which acknowledges it once every result and
// error message is confirmed, or to Drop if there is nothing to write.
func (p *Parser) handle(input *pulsarx.Input) error {
	outputs := p.parse(input)
	if len(outputs) == 0 {
		return input.Drop()
	}
	return pulsarx.Write(context.Background(), []*pulsarx.Input{input}, outputs...)
}

// parse returns everything to write for a message: the results of the filters
// and, if there is an error topic, the original once for each failure.
func (p *Parser) parse(message pulsar.Message) []pulsarx.Output {
	start := time.Now()
	defer func() { p.metrics.duration.Observe(time.Since(start).Seconds()) }()

	value, err := jq.Decode(message.Payload())
	if err != nil {
		p.metrics.invalid.Inc()
		return p.fail(message, "", err.Error(), err.Error())
	}
	var outputs []pulsarx.Output
	for _, filter := range p.options.Filters {
		metrics := p.metrics.filters[filter.Name]
		filterStart := time.Now()
		results, err := filter.Run(value, p.options.Limits)
		metrics.duration.Observe(time.Since(filterStart).Seconds())
		switch {
		case err != nil:
			switch {
			case err.Timeout:
				metrics.timeouts.Inc()
			case err.TooMuch:
				metrics.limits.Inc()
			default:
				metrics.errors.Inc()
			}
			outputs = append(outputs, p.fail(message, filter.Name, err.Reason, err.Error())...)
		case len(results) == 0:
			metrics.noOutput.Inc()
		}
		// Pulsar decides what is too large, so this failure is known only when the
		// results are written. It counts once, even with several such results.
		var once sync.Once
		tooLarge := func() (failure []pulsarx.Output) {
			once.Do(func() {
				metrics.tooLarge.Inc()
				failure = p.fail(message, filter.Name, tooLargeReason, tooLargeReason)
			})
			return failure
		}
		for _, result := range results {
			metrics.results.Inc()
			outputs = append(outputs, pulsarx.Output{
				Producer: p.options.Results,
				Message:  copyOf(message, result, message.Properties()),
				TooLarge: tooLarge,
			})
		}
	}
	return outputs
}

// fail records a failure. The log gets a reason without any content of the
// message. The error topic gets the full reason, next to the original message.
func (p *Parser) fail(message pulsar.Message, filter, safeReason, fullReason string) []pulsarx.Output {
	attrs := []any{"source_topic", message.Topic(), "message_id", fmt.Sprint(message.ID()), "reason", safeReason}
	if filter != "" {
		attrs = append(attrs, "filter", filter)
	}
	drop := func(why string) []pulsarx.Output {
		p.metrics.failuresDropped.Inc()
		p.failures.warn("a failed message was dropped, because "+why, attrs...)
		return nil
	}
	if p.options.Errors == nil {
		return drop("there is no error topic")
	}
	p.failures.warn("a failed message goes to the error topic", attrs...)

	properties := maps.Clone(message.Properties())
	if properties == nil {
		properties = map[string]string{}
	}
	if len(fullReason) > maxReasonLength {
		fullReason = fullReason[:maxReasonLength] + "..."
	}
	properties[ReasonProperty] = strings.ToValidUTF8(fullReason, "")
	delete(properties, FilterProperty) // from an earlier failure of this message
	if filter != "" {
		properties[FilterProperty] = filter
	}
	withoutReason := maps.Clone(properties)
	delete(withoutReason, ReasonProperty)
	return []pulsarx.Output{{
		Producer: p.options.Errors,
		Message:  copyOf(message, message.Payload(), properties),
		// The original can be almost as large as Pulsar accepts.
		TooLarge: func() []pulsarx.Output {
			return []pulsarx.Output{{
				Producer: p.options.Errors,
				Message:  copyOf(message, message.Payload(), withoutReason),
				TooLarge: func() []pulsarx.Output { return drop("it is too large for the error topic") },
			}}
		},
	}}
}

// copyOf creates a message that keeps the key and event time of the original.
func copyOf(original pulsar.Message, payload []byte, properties map[string]string) *pulsar.ProducerMessage {
	return &pulsar.ProducerMessage{
		Payload:     payload,
		Key:         original.Key(),
		OrderingKey: original.OrderingKey(),
		Properties:  properties,
		EventTime:   original.EventTime(),
	}
}
