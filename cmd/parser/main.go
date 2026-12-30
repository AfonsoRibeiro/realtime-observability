// The parser reads JSON messages from Pulsar, transforms them with jq filters
// and writes the results to another topic.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
	"github.com/AfonsoRibeiro/realtime-observability/internal/jq"
	"github.com/AfonsoRibeiro/realtime-observability/internal/parser"
	"github.com/AfonsoRibeiro/realtime-observability/internal/pulsarx"
	"github.com/AfonsoRibeiro/realtime-observability/internal/telemetry"
)

// Together less than the 30 seconds that Kubernetes gives a program to stop.
const (
	finishTimeout = 20 * time.Second // for the messages in progress
	closeTimeout  = 5 * time.Second  // for closing the connections
	serverTimeout = 2 * time.Second  // for the HTTP server
)

type settings struct {
	source, dest  *config.Connection
	telemetry     *telemetry.Settings
	filtersDir    *string
	sourceTopics  []string
	subscription  *string
	destTopic     string
	errorTopic    string
	workers       *int
	filterTimeout *time.Duration
	maxResults    *int
	maxResultsMB  *int
}

func register(set *config.Set) *settings {
	s := &settings{source: set.Connection(config.Source), dest: set.Connection(config.Dest)}
	s.filtersDir = set.String("filters-dir", "", "folder with the *.jq filter files", config.Required())
	set.Var("source-topics", "", "full names of the topics to read, separated by commas", func(raw string) error {
		s.sourceTopics = nil
		for topic := range strings.SplitSeq(raw, ",") {
			topic = strings.TrimSpace(topic)
			if err := pulsarx.CheckTopic(topic); err != nil {
				return err
			}
			s.sourceTopics = append(s.sourceTopics, topic)
		}
		return nil
	}, config.Required())
	s.subscription = set.String("source-subscription", "", "name of the subscription, shared by all copies of the program", config.Required())
	topic := func(target *string) func(string) error {
		return func(raw string) error {
			*target = raw
			return pulsarx.CheckTopic(raw)
		}
	}
	set.Var("dest-topic", "", "full name of the topic for the results", topic(&s.destTopic), config.Required())
	set.Var("error-topic", "", "full name of the topic for messages that failed, on the dest connection; without it they are dropped",
		topic(&s.errorTopic))
	s.workers = set.Int("workers", 4, 1, 1000, "messages parsed at the same time")
	s.filterTimeout = set.Duration("filter-timeout", time.Second, "longest time one filter may run on one message")
	s.maxResults = set.Int("max-results", 10_000, 1, 1_000_000, "most results one filter may produce for one message")
	s.maxResultsMB = set.Int("max-results-mb", 50, 1, 1000, "largest size of all the results of one filter for one message, in MB")
	s.telemetry = telemetry.Register(set)
	return s
}

func main() {
	set := config.New("parser")
	s := register(set)
	set.LoadOrExit()
	logger := telemetry.NewLogger(os.Stdout, s.telemetry.LogLevel)
	logger.Info("starting the parser", telemetry.Build(), "settings", set)
	if err := run(s, logger); err != nil {
		logger.Error("the parser stopped because of a problem", "error", err)
		os.Exit(1)
	}
	logger.Info("the parser stopped")
}

func run(s *settings, logger *slog.Logger) (err error) {
	if err := checkNoLoop(s); err != nil {
		return err
	}
	filters, err := jq.Load(*s.filtersDir)
	if err != nil {
		return err
	}
	for _, filter := range filters {
		logger.Info("loaded a filter", "filter", filter.Name)
	}

	registry := telemetry.NewRegistry()
	server := telemetry.NewServer(s.telemetry, logger, registry)
	if err := server.Start(); err != nil {
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), serverTimeout)
		defer cancel()
		server.Shutdown(ctx)
	}()

	options := pulsarx.Options{Logger: logger, Metrics: pulsarx.NewMetrics(registry)}
	source, err := pulsarx.Connect(*s.source, options)
	if err != nil {
		return err
	}
	dest, err := pulsarx.Connect(*s.dest, options)
	if err != nil {
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), finishTimeout)
		defer cancel()
		err = errors.Join(err, pulsarx.Shutdown(ctx, closeTimeout, source, dest))
	}()

	results, err := dest.NewProducer(pulsarx.ProducerOptions{Topic: s.destTopic})
	if err != nil {
		return err
	}
	var failed *pulsarx.Producer
	if s.errorTopic != "" {
		if failed, err = dest.NewProducer(pulsarx.ProducerOptions{Topic: s.errorTopic}); err != nil {
			return err
		}
	} else {
		logger.Warn("there is no error topic: messages that fail will be dropped")
	}
	// Last, so that no message is received before everything else works. A new
	// subscription starts with the oldest message, so none is missed.
	consumer, err := source.Subscribe(pulsarx.ConsumerOptions{
		Topics: s.sourceTopics, Subscription: *s.subscription,
		Type: pulsar.Shared, InitialPosition: pulsar.SubscriptionPositionEarliest,
	})
	if err != nil {
		return err
	}

	// Until here a signal ends the program at once, as nothing is in progress.
	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	p := parser.New(parser.Options{
		Logger: logger, Registerer: registry,
		Filters: filters, Workers: *s.workers,
		Limits: jq.Limits{Time: *s.filterTimeout, Results: *s.maxResults, Bytes: *s.maxResultsMB << 20},
		Source: consumer, Results: results, Errors: failed,
	})
	finished := make(chan error, 1)
	go func() { finished <- p.Run() }()
	server.AddReadinessCheck("source", source.Ready)
	server.AddReadinessCheck("dest", dest.Ready)
	logger.Info("the parser is running")

	// Stopping is the only way to recover from a closed consumer or producer: the
	// platform starts the program again, with new connections.
	select {
	case <-stop.Done():
		logger.Info("asked to stop, finishing the messages in progress")
		return nil
	case err := <-finished:
		return fmt.Errorf("reading messages: %w", err)
	case <-source.Closed():
		return source.Ready()
	case <-dest.Closed():
		return dest.Ready()
	}
}
