package pulsarx

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Shutdown stops all the given clients in the order that loses no messages. Give
// it every client of the program in the same call.
//
// It stops receiving, waits for the inputs in progress until ctx ends, and then
// closes everything. Inputs that did not finish in time stay unacknowledged, so
// Pulsar delivers them again. In that case it returns an error saying how many.
//
// Closing waits for answers from Pulsar, for at most closeTimeout. This time is
// added to the time until ctx ends: a program that must stop within 30 seconds
// can wait 20 seconds for its inputs and give closing 5. If closing takes longer,
// Shutdown returns an error without waiting for it. No input is lost, but
// acknowledgements that were not sent yet can be, and Pulsar then delivers those
// inputs again.
func Shutdown(ctx context.Context, closeTimeout time.Duration, clients ...*Client) error {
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

	// Closing a consumer can block. A Write waiting for space in a queue must not
	// wait for that too.
	for _, p := range producers {
		p.cancel()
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
