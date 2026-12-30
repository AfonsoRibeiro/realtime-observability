//go:build local

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	pulsarlog "github.com/apache/pulsar-client-go/pulsar/log"
)

const pulsarAddress = "localhost:26651"

// setup connects to the deployment of the plan, which must be running.
func setup(t *testing.T) local {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	l := local{root, os.Getenv("PLAN")}
	if err := checkPlan(l.plan); err != nil {
		t.Fatal(err)
	}
	if err := l.mustConnect(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(l.folder("programs")); err != nil {
		t.Fatalf("%s is not deployed from this folder: run make local-up", l.plan)
	}
	if err := l.waitFor(l.plan, []string{"parser"}); err != nil {
		t.Fatalf("%v: run make local-up", err)
	}
	return l
}

func (l local) run(t *testing.T, args ...string) string {
	t.Helper()
	output, err := l.kubectl(l.plan, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("kubectl %v: %v\n%s", args, err, output)
	}
	return string(output)
}

func (l local) topic(name string) string { return "persistent://example/" + l.plan + "/" + name }

func (l local) clientFile(name string) string { return filepath.Join(l.root, stateDir, "client", name) }

func eventually(t *testing.T, limit time.Duration, what string, check func() (got string, ok bool)) {
	t.Helper()
	for deadline := time.Now().Add(limit); ; time.Sleep(200 * time.Millisecond) {
		got, ok := check()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after %s, still not true: %s. Last seen: %s", limit, what, got)
		}
	}
}

// parserPod waits until there is only one, as an old one can still be stopping.
func (l local) parserPod(t *testing.T) (name string) {
	t.Helper()
	eventually(t, time.Minute, "there is exactly one parser pod", func() (string, bool) {
		pods := strings.Fields(l.run(t, "get", "pods", "-l", "app.kubernetes.io/name=parser", "-o", "name"))
		if len(pods) == 1 {
			name = strings.TrimPrefix(pods[0], "pod/")
		}
		return fmt.Sprint(pods), len(pods) == 1
	})
	return name
}

type result struct {
	ID   string `json:"id"`
	Test string `json:"test"` // only from the changed filter
	body string
}

// traffic sends messages and collects what the parser writes.
type traffic struct {
	producer pulsar.Producer
	prefix   string // different in every run, to ignore other messages

	mu      sync.Mutex
	results map[string]result // by topic and ID
}

func (l local) newTraffic(t *testing.T) *traffic {
	t.Helper()
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL:                   "pulsar+ssl://" + pulsarAddress,
		TLSTrustCertsFilePath: l.clientFile("ca.crt"),
		Authentication:        pulsar.NewAuthenticationTLS(l.clientFile("tls.crt"), l.clientFile("tls.key")),
		Logger:                pulsarlog.NewLoggerWithSlog(slog.New(slog.DiscardHandler)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	tr := &traffic{prefix: fmt.Sprintf("%d-", time.Now().UnixNano()), results: map[string]result{}}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	for _, topic := range []string{"output", "errors"} {
		reader, err := client.CreateReader(pulsar.ReaderOptions{Topic: l.topic(topic), StartMessageID: pulsar.LatestMessageID()})
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			for {
				message, err := reader.Next(ctx)
				if err != nil {
					return
				}
				var r result
				if json.Unmarshal(message.Payload(), &r) == nil && strings.HasPrefix(r.ID, tr.prefix) {
					r.body = string(message.Payload())
					tr.mu.Lock()
					tr.results[topic+" "+r.ID] = r
					tr.mu.Unlock()
				}
			}
		}()
	}
	tr.producer, err = client.CreateProducer(pulsar.ProducerOptions{Topic: l.topic("input")})
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

// send sends a message, with its ID in place of %s, and waits for Pulsar.
func (tr *traffic) send(id, format string) error {
	_, err := tr.producer.Send(context.Background(), &pulsar.ProducerMessage{Payload: fmt.Appendf(nil, format, tr.prefix+id)})
	return err
}

func (tr *traffic) result(topic, id string) result {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.results[topic+" "+id]
}

// expect waits until every ID has a result in a topic.
func (tr *traffic) expect(t *testing.T, topic string, ids []string) {
	t.Helper()
	eventually(t, time.Minute, "every message has its result in "+topic, func() (string, bool) {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		var missing []string
		for _, id := range ids {
			if _, ok := tr.results[topic+" "+tr.prefix+id]; !ok {
				missing = append(missing, id)
			}
		}
		return fmt.Sprintf("%d of %d missing: %.200s", len(missing), len(ids), fmt.Sprint(missing)), len(missing) == 0
	})
}

const request = `{"id":"%s","type":"request","service":"service-a","duration_ms":1500}`

// during sends messages all the time while something happens, and checks that
// none is lost. It returns the traffic and the ID of the last message.
func (l local) during(t *testing.T, happens func()) (*traffic, string) {
	t.Helper()
	tr := l.newTraffic(t)
	stop, finished := make(chan struct{}), make(chan error, 1)
	var ids []string
	go func() {
		for {
			select {
			case <-stop:
				finished <- nil
				return
			case <-time.After(5 * time.Millisecond):
				id := strconv.Itoa(len(ids))
				if err := tr.send(id, request); err != nil {
					finished <- err
					return
				}
				ids = append(ids, id)
			}
		}
	}()
	func() {
		defer close(stop)
		happens()
	}()
	if err := <-finished; err != nil {
		t.Fatalf("send: %v", err)
	}
	if err := tr.send("last", request); err != nil {
		t.Fatal(err)
	}
	ids = append(ids, "last")
	tr.expect(t, "output", ids)
	t.Logf("all %d messages arrived", len(ids))
	return tr, tr.prefix + "last"
}

// Every message has the expected result, and Prometheus counts the same.
func TestLocalResultsAndMetrics(t *testing.T) {
	l := setup(t)
	pod := l.parserPod(t)
	expected := map[string]float64{
		`pipeline_messages_received_total{subscription="example-parser"}`:         100,
		`pipeline_messages_acknowledged_total{subscription="example-parser"}`:     100,
		`pipeline_messages_dropped_total{subscription="example-parser"}`:          30,
		`pipeline_messages_written_total{topic="` + l.topic("output") + `"}`:      60,
		`pipeline_messages_written_total{topic="` + l.topic("errors") + `"}`:      10,
		`pipeline_parser_filter_results_total{filter="requests"}`:                 60,
		`pipeline_parser_filter_failures_total{filter="required",reason="error"}`: 10,
	}
	before := map[string]float64{}
	metrics := l.run(t, "get", "--raw", "/api/v1/namespaces/"+l.plan+"/pods/"+pod+":7700/proxy/metrics")
	for line := range strings.Lines(metrics) {
		if series, value, ok := strings.Cut(strings.TrimSpace(line), "} "); ok {
			before[series+"}"], _ = strconv.ParseFloat(value, 64)
		}
	}

	tr := l.newTraffic(t)
	var requests, incomplete []string
	for i := range 100 {
		id, message := strconv.Itoa(i), request
		switch {
		case i%10 < 6:
			requests = append(requests, id)
		case i%10 < 9:
			message = `{"id":"%s","type":"other","service":"service-a"}`
		default:
			message = `{"id":"%s","type":"other"}`
			incomplete = append(incomplete, id)
		}
		if err := tr.send(id, message); err != nil {
			t.Fatal(err)
		}
	}
	tr.expect(t, "output", requests)
	tr.expect(t, "errors", incomplete)
	want := fmt.Sprintf(`{"duration_seconds":1.5,"id":"%s0","service":"service-a"}`, tr.prefix)
	if got := tr.result("output", tr.prefix+"0").body; got != want {
		t.Errorf("got result %s, want %s", got, want)
	}

	for series, count := range expected {
		query := strings.TrimSuffix(series, "}") + fmt.Sprintf(`,program="parser",namespace=%q,pod=%q}`, l.plan, pod)
		want := before[series] + count
		eventually(t, 30*time.Second, fmt.Sprintf("Prometheus has %v for %s", want, query), func() (string, bool) {
			got, err := prometheus(query)
			return fmt.Sprintf("%v (error: %v)", got, err), err == nil && got == want
		})
	}
}

func prometheus(query string) (float64, error) {
	response, err := http.Get("http://localhost:29090/api/v1/query?query=" + url.QueryEscape(query))
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	var answer struct {
		Data struct {
			Result []struct{ Value [2]any }
		}
	}
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
		return 0, err
	}
	if len(answer.Data.Result) != 1 {
		return 0, fmt.Errorf("%d series", len(answer.Data.Result))
	}
	return strconv.ParseFloat(fmt.Sprint(answer.Data.Result[0].Value[1]), 64)
}

// A changed filter replaces the parser by itself, and no message is lost.
func TestLocalFilterChange(t *testing.T) {
	l := setup(t)
	file := filepath.Join(l.folder("programs"), "parser/filters/requests.jq")
	original, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	deploy := func(filter []byte) {
		if err := os.WriteFile(file, filter, 0o600); err != nil {
			t.Error(err)
		}
		if err := l.applyPrograms(); err != nil {
			t.Error(err)
		} else if err := l.waitFor(l.plan, []string{"parser"}); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { deploy(original) })

	before := l.parserPod(t)
	tr, last := l.during(t, func() {
		deploy([]byte(string(original) + `| . + {test: "changed"}` + "\n"))
		if after := l.parserPod(t); after == before {
			t.Errorf("the pod %s was not replaced", before)
		}
	})
	if got := tr.result("output", last); got.Test != "changed" {
		t.Errorf("the last message did not use the new filter: %s", got.body)
	}
}

// Deleting the pod while messages arrive loses none.
func TestLocalPodDeletion(t *testing.T) {
	l := setup(t)
	l.during(t, func() {
		l.run(t, "delete", "pod", l.parserPod(t))
		if err := l.waitFor(l.plan, []string{"parser"}); err != nil {
			t.Error(err)
		}
	})
}

// The cluster refuses root, and the parser runs with a user that OpenShift
// could have chosen.
func TestLocalPodSecurity(t *testing.T) {
	l := setup(t)
	const user = "1000660000"
	if got := l.run(t, "get", "pod", l.parserPod(t), "-o", "jsonpath={.spec.securityContext.runAsUser}"); got != user {
		t.Errorf("the parser runs as %q, want %s", got, user)
	}
	pod := func(user int) string {
		return fmt.Sprintf(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"user-test"},"spec":{
			"securityContext":{"runAsNonRoot":%t,"runAsUser":%d,"seccompProfile":{"type":"RuntimeDefault"}},
			"containers":[{"name":"test","image":"example","securityContext":{
				"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}}]}}`, user != 0, user)
	}
	create := func(user int) (string, error) {
		cmd := l.kubectl(l.plan, "create", "--dry-run=server", "-f", "-")
		cmd.Stdin = strings.NewReader(pod(user))
		output, err := cmd.CombinedOutput()
		return string(output), err
	}
	if output, err := create(0); err == nil || !strings.Contains(output, `violates PodSecurity "restricted`) {
		t.Errorf("a pod that runs as root was not refused: %v %s", err, output)
	}
	if output, err := create(1000); err != nil {
		t.Errorf("the same pod without root was refused: %v %s", err, output)
	}
}

// Pulsar refuses a client without a certificate, and accepts it with one.
func TestLocalClientCertificate(t *testing.T) {
	l := setup(t)
	ca, err := os.ReadFile(l.clientFile("ca.crt"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca)
	// With TLS 1.3 the client only knows that it was refused when it reads. If it
	// is accepted, Pulsar waits for the first command and the read times out.
	connect := func(certificates ...tls.Certificate) error {
		connection, err := tls.Dial("tcp", pulsarAddress, &tls.Config{RootCAs: roots, Certificates: certificates})
		if err != nil {
			return err
		}
		defer connection.Close()
		connection.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, err = io.ReadFull(connection, make([]byte, 1))
		return err
	}
	if err := connect(); err == nil || !strings.Contains(err.Error(), "remote error: tls:") {
		t.Errorf("a client without a certificate was not refused: %v", err)
	}
	pair, err := tls.LoadX509KeyPair(l.clientFile("tls.crt"), l.clientFile("tls.key"))
	if err != nil {
		t.Fatal(err)
	}
	if err := connect(pair); !os.IsTimeout(err) {
		t.Errorf("a client with a certificate was refused: %v", err)
	}
}
