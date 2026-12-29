package pulsarx

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// closeTimeout limits the closing itself, which waits for answers from Pulsar.
var closeTimeout = 10 * time.Second

// Shutdown stops all the given clients in the order that loses no messages. Give
// it every client of the program in the same call.
//
// It stops receiving, waits for the inputs in progress until ctx ends, and then
// closes everything. Inputs that did not finish in time stay unacknowledged, so
// Pulsar delivers them again. In that case it returns an error saying how many.
func Shutdown(ctx context.Context, clients ...*Client) error {
	var consumers []*Consumer
	var producers []*Producer
	for _, c := range clients {
		c.cancel()
		c.mu.Lock()
		c.stopped = true
		consumers = append(consumers, c.consumers...)
		producers = append(producers, c.producers...)
		c.mu.Unlock()
	}

	for _, c := range consumers {
		c.stop()
	}
	unfinished := 0
	for _, c := range consumers {
		unfinished += c.drain(ctx)
	}
	var problems []error
	if unfinished > 0 {
		problems = append(problems, fmt.Errorf("pulsarx: %d messages did not finish in time and will be delivered again", unfinished))
	}

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		// Closing a consumer sends the acknowledgements that are still waiting.
		for _, c := range consumers {
			c.raw.Close()
		}
		for _, p := range producers {
			p.close()
		}
		for _, c := range clients {
			c.raw.Close()
		}
	}()
	select {
	case <-closed:
	case <-time.After(closeTimeout):
		problems = append(problems, errors.New("pulsarx: Pulsar did not answer while closing the connections"))
	}
	return errors.Join(problems...)
}
