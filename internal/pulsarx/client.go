// Package pulsarx connects to Pulsar with client certificates and moves
// messages without losing any.
//
// Received messages have no acknowledge method. An Input leaves the program in
// one of two ways: Write, which acknowledges it once Pulsar has confirmed every
// output, or Drop, which discards it on purpose. If an output fails, or the
// program stops first, Pulsar delivers the input again. Delivery is at least
// once, so a failure can produce duplicates.
package pulsarx

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	pulsarlog "github.com/apache/pulsar-client-go/pulsar/log"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
)

const (
	connectTimeout       = 10 * time.Second
	defaultProbeInterval = 5 * time.Second
	// A connection is not ready when this many probes in a row had no answer.
	probesBeforeStale = 3
)

// ErrStopped is returned for anything attempted after Shutdown.
var ErrStopped = errors.New("pulsarx: stopped")

// Options of a connection.
type Options struct {
	Logger  *slog.Logger
	Metrics *Metrics

	// OperationTimeout limits requests such as subscribing. Default: 30 seconds.
	OperationTimeout time.Duration
	// ProbeInterval is how often the connection is checked. Default: 5 seconds.
	ProbeInterval time.Duration
}

// Client is a connection to Pulsar, which creates consumers and producers.
type Client struct {
	raw     pulsar.Client
	logger  *slog.Logger
	metrics *Metrics

	probeInterval time.Duration
	probeOnce     sync.Once
	ctx           context.Context // ends when the client is stopped
	cancel        context.CancelFunc

	mu        sync.Mutex
	stopped   bool
	consumers []*Consumer
	producers []*Producer
	lastOK    time.Time
	probeErr  error
	closedErr error         // why a consumer or producer was closed for good
	closed    chan struct{} // closed together with setting closedErr
}

// Connect checks the settings and prepares a connection. It does not wait for
// Pulsar: the connection is opened by the first consumer or producer.
func Connect(settings config.Connection, options Options) (*Client, error) {
	logger := options.Logger.With("connection", settings.Name)
	clientOptions, err := buildClientOptions(settings, logger)
	if err != nil {
		return nil, err
	}
	clientOptions.OperationTimeout = options.OperationTimeout
	clientOptions.MetricsRegisterer = options.Metrics.registerer
	clientOptions.CustomMetricsLabels = map[string]string{"connection": settings.Name}
	raw, err := pulsar.NewClient(clientOptions)
	if err != nil {
		return nil, fmt.Errorf("%s connection: %w", settings.Name, err)
	}
	return newClient(raw, logger, options), nil
}

func newClient(raw pulsar.Client, logger *slog.Logger, options Options) *Client {
	c := &Client{
		raw: raw, logger: logger, metrics: options.Metrics, probeInterval: options.ProbeInterval,
		closed: make(chan struct{}),
	}
	if c.probeInterval <= 0 {
		c.probeInterval = defaultProbeInterval
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	return c
}

// buildClientOptions applies the connection rules: encrypted, with a client
// certificate and a verified server, unless insecure connections are allowed.
func buildClientOptions(settings config.Connection, logger *slog.Logger) (pulsar.ClientOptions, error) {
	setting := func(suffix string) string { return config.EnvName(settings.Name + "-" + suffix) }
	fail := func(format string, args ...any) (pulsar.ClientOptions, error) {
		return pulsar.ClientOptions{}, fmt.Errorf(settings.Name+" connection: "+format, args...)
	}

	scheme, address, found := strings.Cut(settings.PulsarURL, "://")
	scheme = strings.ToLower(scheme)
	encrypted := scheme == "pulsar+ssl"
	switch {
	case !found || address == "":
		return fail("%s must look like pulsar+ssl://host:6651", setting("pulsar-url"))
	case strings.Contains(address, "@"):
		// The address is written to the logs, so it must not hold credentials.
		return fail("%s must not contain a user or password", setting("pulsar-url"))
	case scheme != "pulsar" && !encrypted:
		return fail("%s must start with pulsar+ssl://", setting("pulsar-url"))
	case !encrypted && !settings.AllowInsecure:
		return fail("%s is not encrypted: use pulsar+ssl://, or set %s=true for local use only",
			setting("pulsar-url"), setting("allow-insecure"))
	}

	options := pulsar.ClientOptions{
		URL:               scheme + "://" + address,
		ConnectionTimeout: connectTimeout,
		Logger:            pulsarlog.NewLoggerWithSlog(slog.New(atLeastInfo{logger.Handler()})),
	}
	if !encrypted {
		logger.Warn("insecure connection to Pulsar: not encrypted")
		return options, nil
	}

	for _, file := range []struct{ path, setting string }{
		{settings.TLSCertFile, setting("tls-cert-file")},
		{settings.TLSKeyFile, setting("tls-key-file")},
		{settings.TLSCAFile, setting("tls-ca-file")},
	} {
		if file.path == "" && !settings.AllowInsecure {
			return fail("%s is missing", file.setting)
		}
	}

	if settings.TLSCertFile != "" || settings.TLSKeyFile != "" {
		if _, err := tls.LoadX509KeyPair(settings.TLSCertFile, settings.TLSKeyFile); err != nil {
			return fail("cannot use %s and %s: %w", setting("tls-cert-file"), setting("tls-key-file"), err)
		}
		// Reads the files again for every connection, so renewed certificates
		// are picked up. It also identifies the client to the broker, which
		// setting only the TLS file options would not do.
		options.Authentication = pulsar.NewAuthenticationTLS(settings.TLSCertFile, settings.TLSKeyFile)
	}
	if settings.TLSCAFile != "" {
		if err := checkCAFile(settings.TLSCAFile); err != nil {
			return fail("cannot use %s: %w", setting("tls-ca-file"), err)
		}
		options.TLSTrustCertsFilePath = settings.TLSCAFile // also read again every time
	}

	// The server's hostname is always verified here, although the client's
	// TLSValidateHostname option is left off. While it is off, Go compares the
	// certificate with the host that is being connected to. Turning it on would
	// compare every broker with the first host of the URL instead, which is
	// wrong for a cluster where each broker has its own name.
	options.TLSAllowInsecureConnection = settings.AllowInsecure
	if settings.AllowInsecure {
		logger.Warn("insecure connection to Pulsar: the server's certificate is not verified")
	}
	return options, nil
}

func checkCAFile(path string) error {
	content, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !x509.NewCertPool().AppendCertsFromPEM(content) {
		return errors.New("no certificate found in " + path)
	}
	return nil
}

// Ready returns nil while Pulsar is answering, and otherwise what is wrong. It
// never blocks, so it can be used as a readiness check.
func (c *Client) Ready() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.stopped:
		return ErrStopped
	case c.closedErr != nil:
		return c.closedErr
	case c.probeErr != nil:
		return fmt.Errorf("Pulsar is not reachable: %w", c.probeErr)
	case c.lastOK.IsZero():
		return errors.New("not connected to Pulsar yet")
	case time.Since(c.lastOK) > probesBeforeStale*c.probeInterval:
		return errors.New("Pulsar is not answering")
	}
	return nil
}

// Closed returns a channel that is closed when Pulsar's client has closed a
// consumer or producer for good, for example because its topic was terminated or
// deleted. Only a new connection can recover from that, so the program should
// stop. Ready then returns the reason. Shutdown does not count.
func (c *Client) Closed() <-chan struct{} { return c.closed }

// closedForGood records that Pulsar's client closed a consumer or producer.
func (c *Client) closedForGood(what string, cause error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped || c.closedErr != nil {
		return
	}
	c.closedErr = fmt.Errorf("the Pulsar client closed the %s for good: %w", what, cause)
	close(c.closed)
	c.logger.Error("the Pulsar client closed the "+what+" for good, only a restart can recover", "error", cause)
}

// checkProducers looks for producers that Pulsar's client has closed.
func (c *Client) checkProducers() {
	c.mu.Lock()
	producers := c.producers[:len(c.producers):len(c.producers)]
	c.mu.Unlock()
	for _, p := range producers {
		p.check()
	}
}

// connected is called when a consumer or producer was created, which proves
// that the connection works. From then on it is checked regularly, by asking
// about a topic that is known to be in use.
func (c *Client) connected(topic string) {
	c.recordProbe(nil)
	c.probeOnce.Do(func() {
		go func() {
			ticker := time.NewTicker(c.probeInterval)
			defer ticker.Stop()
			for {
				select {
				case <-c.ctx.Done():
					return
				case <-ticker.C:
					c.checkProducers()
					_, err := c.raw.TopicPartitions(topic)
					c.recordProbe(err)
				}
			}
		}()
	})
}

func (c *Client) recordProbe(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.probeErr = err
	if err == nil {
		c.lastOK = time.Now()
	}
}

// atLeastInfo removes the debug logs of the Pulsar client, because they contain
// whole messages.
type atLeastInfo struct{ slog.Handler }

func (h atLeastInfo) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= slog.LevelInfo && h.Handler.Enabled(ctx, level)
}

func (h atLeastInfo) WithAttrs(attrs []slog.Attr) slog.Handler {
	return atLeastInfo{h.Handler.WithAttrs(attrs)}
}

func (h atLeastInfo) WithGroup(name string) slog.Handler {
	return atLeastInfo{h.Handler.WithGroup(name)}
}
