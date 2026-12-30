package pulsarx

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
	"github.com/AfonsoRibeiro/realtime-observability/internal/pulsartest"
)

func testOptions(logs *pulsartest.LogBuffer) Options {
	return Options{
		Logger:           slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Metrics:          NewMetrics(prometheus.NewRegistry()),
		OperationTimeout: 5 * time.Second,
	}
}

func TestConnectionRules(t *testing.T) {
	t.Parallel()
	ca := pulsartest.NewAuthority("ca")
	valid := pulsartest.TLSSettings(t, "pulsar+ssl://localhost:6651", ca.Issue("client"), ca)
	other := filepath.Join(t.TempDir(), "other.key")
	pulsartest.WriteFile(t, other, ca.Issue("other").Key)

	tests := []struct {
		name        string
		change      func(*config.Connection)
		wantError   string // empty when accepted
		wantWarning bool
	}{
		{"complete", func(*config.Connection) {}, "", false},
		{"several hosts", func(c *config.Connection) { c.PulsarURL = "pulsar+ssl://a:6651,b:6651" }, "", false},
		{"unencrypted", func(c *config.Connection) { c.PulsarURL = "pulsar://a:6650" }, "SOURCE_PULSAR_URL is not encrypted", false},
		{"unencrypted in capitals", func(c *config.Connection) { c.PulsarURL = "PULSAR://a:6650" }, "not encrypted", false},
		{"unencrypted but allowed", func(c *config.Connection) {
			*c = config.Connection{Name: "source", PulsarURL: "pulsar://a:6650", AllowInsecure: true}
		}, "", true},
		{"unverified but allowed", func(c *config.Connection) {
			*c = config.Connection{Name: "source", PulsarURL: "pulsar+ssl://a:6651", AllowInsecure: true}
		}, "", true},
		{"HTTP", func(c *config.Connection) { c.PulsarURL = "https://a" }, "must start with pulsar+ssl://", false},
		{"HTTP is never allowed", func(c *config.Connection) { c.PulsarURL, c.AllowInsecure = "http://a", true }, "must start with", false},
		{"no scheme", func(c *config.Connection) { c.PulsarURL = "a:6651" }, "must look like", false},
		{"credentials", func(c *config.Connection) { c.PulsarURL = "pulsar+ssl://user:do-not-show-me@a:6651" }, "must not contain a user", false},
		{"no certificate", func(c *config.Connection) { c.TLSCertFile = "" }, "SOURCE_TLS_CERT_FILE is missing", false},
		{"no key", func(c *config.Connection) { c.TLSKeyFile = "" }, "SOURCE_TLS_KEY_FILE is missing", false},
		{"no CA", func(c *config.Connection) { c.TLSCAFile = "" }, "SOURCE_TLS_CA_FILE is missing", false},
		{"key of another certificate", func(c *config.Connection) { c.TLSKeyFile = other }, "cannot use SOURCE_TLS_CERT_FILE and SOURCE_TLS_KEY_FILE", false},
		{"missing file", func(c *config.Connection) { c.TLSCertFile = "/does/not/exist" }, "/does/not/exist", false},
		{"CA file without certificates", func(c *config.Connection) { c.TLSCAFile = other }, "no certificate found", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			settings, logs := valid, &pulsartest.LogBuffer{}
			tt.change(&settings)
			client, err := Connect(settings, testOptions(logs))
			if client != nil {
				client.raw.Close()
			}
			if tt.wantError == "" && err != nil || tt.wantError != "" && (err == nil || !strings.Contains(err.Error(), tt.wantError)) {
				t.Errorf("got error %v, want %q", err, tt.wantError)
			}
			if got := strings.Contains(logs.String(), "insecure connection"); got != tt.wantWarning {
				t.Errorf("warning: got %t, want %t", got, tt.wantWarning)
			}
			if err != nil && strings.Contains(err.Error()+logs.String(), "do-not-show-me") {
				t.Error("the password in the address was shown")
			}
		})
	}
}

// tlsServer accepts TLS connections and records who connected. It does not
// speak Pulsar, so the client keeps connecting again until its time limit.
type tlsServer struct {
	port string

	mu      sync.Mutex
	config  *tls.Config
	clients []string
}

func newTLSServer(t *testing.T, server pulsartest.Identity, trusted *pulsartest.Authority) *tlsServer {
	t.Helper()
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { socket.Close() })
	_, port, _ := net.SplitHostPort(socket.Addr().String())
	s := &tlsServer{port: port}
	s.use(server, trusted)
	go func() {
		for {
			conn, err := socket.Accept()
			if err != nil {
				return
			}
			go s.handle(conn)
		}
	}()
	return s
}

func (s *tlsServer) use(server pulsartest.Identity, trusted *pulsartest.Authority) {
	pool := x509.NewCertPool()
	pool.AddCert(trusted.Cert)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.config = &tls.Config{
		Certificates: []tls.Certificate{pulsartest.Must(tls.X509KeyPair(server.Cert, server.Key))},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	}
}

func (s *tlsServer) handle(conn net.Conn) {
	defer conn.Close()
	s.mu.Lock()
	secure := tls.Server(conn, s.config)
	s.mu.Unlock()
	secure.SetDeadline(time.Now().Add(5 * time.Second))
	if secure.Handshake() == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.clients = append(s.clients, secure.ConnectionState().PeerCertificates[0].Subject.CommonName)
	}
}

func (s *tlsServer) sawClient(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, client := range s.clients {
		if client == name {
			return true
		}
	}
	return false
}

// tryToSubscribe keeps the client connecting in the background.
func tryToSubscribe(t *testing.T, settings config.Connection, logs *pulsartest.LogBuffer) {
	t.Helper()
	client, err := Connect(settings, testOptions(logs))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.raw.Subscribe(pulsar.ConsumerOptions{Topic: exampleTopic, SubscriptionName: "example"})
	}()
	t.Cleanup(func() {
		client.raw.Close()
		<-done
	})
}

func TestRenewedCertificatesAreUsedByNewConnections(t *testing.T) {
	t.Parallel()
	oldCA, newCA := pulsartest.NewAuthority("old CA"), pulsartest.NewAuthority("new CA")
	server := newTLSServer(t, oldCA.Issue("server", "localhost"), oldCA)
	settings := pulsartest.TLSSettings(t, "pulsar+ssl://localhost:"+server.port, oldCA.Issue("old client"), oldCA)
	tryToSubscribe(t, settings, &pulsartest.LogBuffer{})
	pulsartest.Eventually(t, 4*time.Second, "the first certificate", func() bool { return server.sawClient("old client") })

	// The client, the server and the CA are all renewed. The client is not restarted.
	pulsartest.ReplaceFiles(t, settings, newCA.Issue("new client"), newCA)
	server.use(newCA.Issue("server", "localhost"), newCA)
	pulsartest.Eventually(t, 4*time.Second, "the renewed certificate", func() bool { return server.sawClient("new client") })
}

func TestServerHostnameIsVerified(t *testing.T) {
	t.Parallel()
	ca := pulsartest.NewAuthority("ca")
	server := newTLSServer(t, ca.Issue("server", "other.example"), ca)
	settings := pulsartest.TLSSettings(t, "pulsar+ssl://localhost:"+server.port, ca.Issue("client"), ca)
	logs := &pulsartest.LogBuffer{}
	tryToSubscribe(t, settings, logs)
	pulsartest.Eventually(t, 4*time.Second, "a hostname error", func() bool {
		return strings.Contains(logs.String(), "certificate is valid for other.example, not localhost")
	})
	if server.sawClient("client") {
		t.Error("the connection was accepted")
	}
}

// In a cluster each server is checked against its own name, not the first one.
func TestEveryServerIsVerifiedByItsOwnName(t *testing.T) {
	t.Parallel()
	ca := pulsartest.NewAuthority("ca")
	server := newTLSServer(t, ca.Issue("server", "localhost"), ca)
	url := "pulsar+ssl://unused.invalid:6651,localhost:" + server.port
	settings := pulsartest.TLSSettings(t, url, ca.Issue("client"), ca)
	tryToSubscribe(t, settings, &pulsartest.LogBuffer{})
	pulsartest.Eventually(t, 4*time.Second, "a connection to the second server", func() bool { return server.sawClient("client") })
}

// fakeClient creates fake consumers and producers, and records what was asked.
type fakeClient struct {
	pulsar.Client
	probe func() error

	consumer        fakeConsumer
	producer        fakeProducer
	consumerOptions pulsar.ConsumerOptions
	producerOptions pulsar.ProducerOptions
	calls           int // how many consumers and producers were asked for
}

func (f *fakeClient) TopicPartitions(string) ([]string, error) { return nil, f.probe() }
func (f *fakeClient) Close()                                   {}

func (f *fakeClient) Subscribe(options pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	f.calls++
	f.consumerOptions = options
	return struct {
		*fakeConsumer
		otherConsumerMethods
	}{&f.consumer, otherConsumerMethods{}}, nil
}

func (f *fakeClient) CreateProducer(options pulsar.ProducerOptions) (pulsar.Producer, error) {
	f.calls++
	f.producerOptions = options
	return struct {
		*fakeProducer
		otherProducerMethods
	}{&f.producer, otherProducerMethods{}}, nil
}

// The methods that this package never calls. The fakes hide the others.
type (
	otherConsumerMethods struct{ pulsar.Consumer }
	otherProducerMethods struct{ pulsar.Producer }
)

func newFakeClient() (*Client, *fakeClient) {
	raw := &fakeClient{probe: func() error { return nil }}
	options := testOptions(&pulsartest.LogBuffer{})
	return newClient(raw, options.Logger, options), raw
}

func TestConsumerOptionsReachTheClient(t *testing.T) {
	t.Parallel()
	for _, topics := range [][]string{{exampleTopic}, {exampleTopic, exampleTopic + "-2", exampleTopic + "-3"}} {
		client, raw := newFakeClient()
		if _, err := client.Subscribe(ConsumerOptions{
			Topics: topics, Subscription: "example", Type: pulsar.KeyShared,
			InitialPosition: pulsar.SubscriptionPositionEarliest, RedeliveryDelay: 7 * time.Second,
		}); err != nil {
			t.Fatal(err)
		}
		got := raw.consumerOptions
		asked := got.Topics
		if got.Topic != "" {
			asked = append([]string{got.Topic}, asked...)
		}
		if !slices.Equal(asked, topics) {
			t.Errorf("subscribed to %q, want %q", asked, topics)
		}
		if got.SubscriptionName != "example" || got.Type != pulsar.KeyShared ||
			got.SubscriptionInitialPosition != pulsar.SubscriptionPositionEarliest || got.NackRedeliveryDelay != 7*time.Second {
			t.Errorf("got other options: %+v", got)
		}
		if err := Shutdown(t.Context(), testCloseTimeout, client); err != nil {
			t.Error(err)
		}
	}
}

func TestSendTimeoutReachesTheClient(t *testing.T) {
	t.Parallel()
	for given, want := range map[time.Duration]time.Duration{0: defaultSendTimeout, 7 * time.Second: 7 * time.Second} {
		client, raw := newFakeClient()
		producer, err := client.NewProducer(ProducerOptions{Topic: exampleTopic, SendTimeout: given})
		if err != nil {
			t.Fatal(err)
		}
		if got := raw.producerOptions; got.SendTimeout != want || got.Topic != exampleTopic {
			t.Errorf("send timeout %v: got %v for topic %q, want %v", given, got.SendTimeout, got.Topic, want)
		}
		if producer.deadline != want+sendGrace {
			t.Errorf("send timeout %v: our own deadline is %v", given, producer.deadline)
		}
		if err := Shutdown(t.Context(), testCloseTimeout, client); err != nil {
			t.Error(err)
		}
	}
}

func TestShutdownClosesWhatTheClientCreated(t *testing.T) {
	t.Parallel()
	client, raw := newFakeClient()
	raw.producer.onClose = func() { raw.consumer.record("close-producer") }
	if _, err := client.Subscribe(ConsumerOptions{Topics: []string{exampleTopic}, Subscription: "example"}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.NewProducer(ProducerOptions{Topic: exampleTopic}); err != nil {
		t.Fatal(err)
	}
	if err := Shutdown(t.Context(), testCloseTimeout, client); err != nil {
		t.Error(err)
	}
	if got := raw.consumer.history(); got != "close close-producer" {
		t.Errorf("got %q, want both to be closed", got)
	}
}

func TestNothingIsCreatedAfterShutdown(t *testing.T) {
	t.Parallel()
	client, raw := newFakeClient()
	raw.producer.onClose = func() { raw.consumer.record("close-producer") }
	if err := Shutdown(t.Context(), testCloseTimeout, client); err != nil {
		t.Fatal(err)
	}
	consumer, err := client.Subscribe(ConsumerOptions{Topics: []string{exampleTopic}, Subscription: "example"})
	if consumer != nil || !errors.Is(err, ErrStopped) {
		t.Errorf("got a consumer: %t, error %v", consumer != nil, err)
	}
	producer, err := client.NewProducer(ProducerOptions{Topic: exampleTopic})
	if producer != nil || !errors.Is(err, ErrStopped) {
		t.Errorf("got a producer: %t, error %v", producer != nil, err)
	}
	// Pulsar had already accepted them, so they must not stay open.
	if got := raw.consumer.history(); got != "close close-producer" {
		t.Errorf("got %q, want both to be closed", got)
	}
}

func TestReady(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var answer error
	blocked := make(chan struct{})
	block := false
	set := func(err error, wait bool) {
		mu.Lock()
		defer mu.Unlock()
		answer, block = err, wait
	}
	raw := &fakeClient{probe: func() error {
		mu.Lock()
		err, wait := answer, block
		mu.Unlock()
		if wait {
			<-blocked
		}
		return err
	}}
	options := testOptions(&pulsartest.LogBuffer{})
	options.ProbeInterval = 20 * time.Millisecond
	client := newClient(raw, options.Logger, options)

	if client.Ready() == nil {
		t.Error("ready before connecting")
	}
	client.connected(exampleTopic)
	if err := client.Ready(); err != nil {
		t.Errorf("not ready after connecting: %v", err)
	}
	set(errors.New("connection refused"), false)
	pulsartest.Eventually(t, 2*time.Second, "not ready after a failure", func() bool { return client.Ready() != nil })
	set(nil, false)
	pulsartest.Eventually(t, 2*time.Second, "ready again", func() bool { return client.Ready() == nil })
	set(nil, true)
	pulsartest.Eventually(t, 2*time.Second, "not ready without an answer", func() bool { return client.Ready() != nil })
	close(blocked)
	set(nil, false)
	pulsartest.Eventually(t, 2*time.Second, "ready once it answers", func() bool { return client.Ready() == nil })
	if err := Shutdown(t.Context(), testCloseTimeout, client); err != nil {
		t.Error(err)
	}
	if !errors.Is(client.Ready(), ErrStopped) {
		t.Error("ready after shutdown")
	}
}

// The client can close a consumer or producer for good, and says so in different
// ways: when asked about an idle producer, as the result of an output, and by
// calling the consumer's listener.
func TestClosedForGood(t *testing.T) {
	t.Parallel()
	cause := errors.New("TopicNotFound")
	for name, closeIt := range map[string]func(*Client, *fakeClient, *Producer){
		"idle producer": func(client *Client, raw *fakeClient, _ *Producer) {
			go raw.producer.answer(pulsar.ErrProducerClosed)
			client.checkProducers()
		},
		"output": func(_ *Client, raw *fakeClient, producer *Producer) {
			go raw.producer.answer(errors.Join(pulsar.ErrTopicTerminated, errors.New("details")))
			producer.send(context.Background(), &pulsar.ProducerMessage{}, func(error) {})
		},
		"consumer": func(_ *Client, raw *fakeClient, _ *Producer) {
			raw.consumerOptions.Interceptors.OnConsumerClose(nil, cause)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			logs := &pulsartest.LogBuffer{}
			options := testOptions(logs)
			raw := &fakeClient{probe: func() error { return nil }}
			// Not buffered, so an answer is always for the call that waits for it.
			raw.producer.pending = make(chan sendCallback)
			client := newClient(raw, options.Logger, options)
			if _, err := client.Subscribe(ConsumerOptions{Topics: []string{exampleTopic}, Subscription: "example"}); err != nil {
				t.Fatal(err)
			}
			producer, err := client.NewProducer(ProducerOptions{Topic: exampleTopic})
			if err != nil {
				t.Fatal(err)
			}
			raw.consumerOptions.Interceptors.OnConsumerClose(nil, nil) // closed by this program
			if err := client.Ready(); err != nil {
				t.Fatalf("not ready before: %v", err)
			}
			pulsartest.Eventually(t, 5*time.Second, "the client to be closed", func() bool {
				closeIt(client, raw, producer)
				select {
				case <-client.Closed():
					return true
				default:
					return false
				}
			})
			if err := client.Ready(); err == nil || !strings.Contains(err.Error(), "for good") {
				t.Errorf("Ready returned %v", err)
			}
			if got := strings.Count(logs.String(), "only a restart can recover"); got != 1 {
				t.Errorf("logged %d times:\n%s", got, logs.String())
			}
		})
	}
}

func TestShutdownIsNotClosedForGood(t *testing.T) {
	t.Parallel()
	client, raw := newFakeClient()
	if _, err := client.Subscribe(ConsumerOptions{Topics: []string{exampleTopic}, Subscription: "example"}); err != nil {
		t.Fatal(err)
	}
	if err := Shutdown(t.Context(), testCloseTimeout, client); err != nil {
		t.Fatal(err)
	}
	raw.consumerOptions.Interceptors.OnConsumerClose(nil, errors.New("late"))
	select {
	case <-client.Closed():
		t.Error("shutting down was reported as a problem")
	default:
	}
}

func TestDebugLogsOfTheClientAreHidden(t *testing.T) {
	t.Parallel()
	logs := &pulsartest.LogBuffer{}
	logger := slog.New(atLeastInfo{testOptions(logs).Logger.Handler()}).With("a", 1).WithGroup("b")
	logger.Debug("whole message")
	logger.Info("useful")
	if strings.Contains(logs.String(), "whole message") || !strings.Contains(logs.String(), "useful") {
		t.Errorf("got:\n%s", logs.String())
	}
}
