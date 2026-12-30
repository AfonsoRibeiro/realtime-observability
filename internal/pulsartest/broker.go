//go:build integration

package pulsartest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/AfonsoRibeiro/realtime-observability/internal/config"
)

// TopicPrefix is the tenant and namespace that a new Pulsar already has.
const TopicPrefix = "persistent://public/default/"

// The version of Pulsar to test with. Change it with PULSAR_VERSION.
const defaultPulsarVersion = "5.0.2"

// Broker is one real Pulsar, shared by all the integration tests. Each test
// uses its own topics.
//
// Clients reach it through small proxies in this process. Their ports are known
// before the container starts, which Pulsar needs because it tells clients
// where to connect. They also let a test cut the connection.
type Broker struct {
	container testcontainers.Container
	admin     string
	CA        *Authority

	Encrypted *Proxy // TLS, client certificate required
	Cuttable  *Proxy // the same, for the one test that cuts the connection
	Plain     *Proxy // not encrypted
}

// Main starts Pulsar, runs the tests of a package and removes it. Use it in
// TestMain, which must exit with the returned code.
func Main(m *testing.M, broker **Broker) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	b, err := startBroker(ctx)
	if b != nil && b.container != nil {
		defer b.container.Terminate(context.Background())
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "start Pulsar:", err)
		return 1
	}
	*broker = b
	return m.Run()
}

func startBroker(ctx context.Context) (*Broker, error) {
	// No helper container for the cleanup: this one is removed at the end, or
	// ends and removes itself if the tests are killed.
	os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")
	const lifetime = "900" // seconds

	version := os.Getenv("PULSAR_VERSION")
	if version == "" {
		version = defaultPulsarVersion
	}
	b := &Broker{CA: NewAuthority("test CA"), Encrypted: newProxy(), Cuttable: newProxy(), Plain: newProxy()}
	server := b.CA.Issue("server", "localhost") // valid for localhost but not for 127.0.0.1
	file := func(name string, content []byte) testcontainers.ContainerFile {
		return testcontainers.ContainerFile{
			Reader: bytes.NewReader(content), ContainerFilePath: "/tmp/" + name, FileMode: 0o644,
		}
	}

	var err error
	b.container, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Started: true,
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "apachepulsar/pulsar:" + version,
			ExposedPorts: []string{"6651/tcp", "6661/tcp", "6660/tcp", "8080/tcp"},
			Files: []testcontainers.ContainerFile{
				file("server.crt", server.Cert), file("server.key", server.Key), file("ca.crt", b.CA.PEM),
			},
			Env: map[string]string{
				"PULSAR_MEM":                                         "-Xms512m -Xmx512m -XX:MaxDirectMemorySize=512m",
				"PULSAR_PREFIX_tlsCertificateFilePath":               "/tmp/server.crt",
				"PULSAR_PREFIX_tlsKeyFilePath":                       "/tmp/server.key",
				"PULSAR_PREFIX_tlsTrustCertsFilePath":                "/tmp/ca.crt",
				"PULSAR_PREFIX_tlsRequireTrustedClientCertOnConnect": "true",
				"PULSAR_PREFIX_bindAddresses": "encrypted:pulsar+ssl://0.0.0.0:6651," +
					"cuttable:pulsar+ssl://0.0.0.0:6661,plain:pulsar://0.0.0.0:6660",
				"PULSAR_PREFIX_internalListenerName": "internal",
				"PULSAR_PREFIX_advertisedListeners": fmt.Sprintf("internal:pulsar://127.0.0.1:6650,"+
					"encrypted:pulsar+ssl://localhost:%s,cuttable:pulsar+ssl://localhost:%s,plain:pulsar://localhost:%s",
					b.Encrypted.Port, b.Cuttable.Port, b.Plain.Port),
			},
			Cmd: []string{"sh", "-c", "bin/apply-config-from-env.py conf/standalone.conf && " +
				"exec timeout " + lifetime + " bin/pulsar standalone --no-functions-worker --no-stream-storage"},
			HostConfigModifier: func(host *container.HostConfig) { host.AutoRemove = true },
			WaitingFor: wait.ForHTTP("/admin/v2/namespaces/public/default").WithPort("8080/tcp").
				WithPollInterval(200 * time.Millisecond).WithStartupTimeout(2 * time.Minute),
		},
	})
	if err != nil {
		return b, err
	}
	for port, use := range map[string]func(string){
		"6651/tcp": b.Encrypted.forwardTo, "6661/tcp": b.Cuttable.forwardTo, "6660/tcp": b.Plain.forwardTo,
		"8080/tcp": func(address string) { b.admin = "http://" + address + "/admin/v2/" },
	} {
		address, err := b.container.PortEndpoint(ctx, port, "")
		if err != nil {
			return b, err
		}
		use(address)
	}
	return b, nil
}

// Settings returns a valid connection through one of the encrypted proxies.
func (b *Broker) Settings(t *testing.T, through *Proxy) config.Connection {
	t.Helper()
	return TLSSettings(t, "pulsar+ssl://localhost:"+through.Port, b.CA.Issue("client"), b.CA)
}

// topicURL returns the address of a topic in the admin API.
func (b *Broker) topicURL(topic string) string {
	return b.admin + strings.Replace(topic, "://", "/", 1)
}

// Backlog returns how many messages of a subscription are not acknowledged,
// according to Pulsar itself.
func (b *Broker) Backlog(t *testing.T, topic, subscription string) int {
	t.Helper()
	response, err := http.Get(b.topicURL(topic) + "/stats?getPreciseBacklog=true")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var stats struct {
		Subscriptions map[string]struct {
			MsgBacklog int `json:"msgBacklog"`
		} `json:"subscriptions"`
	}
	if err := json.NewDecoder(response.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	found, ok := stats.Subscriptions[subscription]
	if !ok {
		t.Fatalf("no subscription %q in %q", subscription, topic)
	}
	return found.MsgBacklog
}

// Terminate makes Pulsar refuse every new message to a topic.
func (b *Broker) Terminate(t *testing.T, topic string) {
	t.Helper()
	response, err := http.Post(b.topicURL(topic)+"/terminate", "application/json", strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode >= 300 {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("terminate %s: %s %s", topic, response.Status, body)
	}
}

// Proxy forwards TCP connections, and can be cut and restored.
type Proxy struct {
	Port string

	mu          sync.Mutex
	target      string
	cut         bool
	connections map[net.Conn]struct{}
}

func newProxy() *Proxy {
	socket := Must(net.Listen("tcp", "127.0.0.1:0"))
	_, port, _ := net.SplitHostPort(socket.Addr().String())
	p := &Proxy{Port: port, connections: map[net.Conn]struct{}{}}
	go func() {
		for {
			client, err := socket.Accept()
			if err != nil {
				return
			}
			go p.handle(client)
		}
	}()
	return p
}

func (p *Proxy) forwardTo(address string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target = address
}

// SetCut cuts every connection and refuses new ones, until it is set to false.
func (p *Proxy) SetCut(cut bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = cut
	if cut {
		for conn := range p.connections {
			conn.Close()
		}
	}
}

func (p *Proxy) track(conn net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cut {
		return false
	}
	p.connections[conn] = struct{}{}
	return true
}

func (p *Proxy) handle(client net.Conn) {
	defer client.Close()
	p.mu.Lock()
	target := p.target
	p.mu.Unlock()
	server, err := net.Dial("tcp", target)
	if err != nil {
		return
	}
	defer server.Close()
	if !p.track(client) {
		return
	}
	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		delete(p.connections, client)
	}()
	go func() {
		defer client.Close()
		defer server.Close()
		io.Copy(server, client)
	}()
	io.Copy(client, server)
}
