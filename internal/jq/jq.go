// Package jq loads jq filters from files and runs them on JSON messages.
//
// Filters cannot read environment variables, files or modules. Results of the
// jq library can share memory with the input, but it never changes its input, so
// many filters can run on the same decoded message, even at the same time.
package jq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/itchyny/gojq"
)

const extension = ".jq"

// Filter is a compiled jq filter. It can be used by many goroutines at once.
type Filter struct {
	// Name is the name of the file, without its extension.
	Name string
	code *gojq.Code
}

// Load compiles every *.jq file of a folder, in name order. Other files and
// hidden entries are ignored, and links are followed, so the folder can be a
// mounted Kubernetes ConfigMap. It fails if any filter is invalid, or if there
// are none.
func Load(dir string) ([]*Filter, error) {
	entries, err := os.ReadDir(dir) // sorted by name
	if err != nil {
		return nil, fmt.Errorf("read the filters folder: %w", err)
	}
	var filters []*Filter
	var problems []error
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") || filepath.Ext(name) != extension {
			continue
		}
		path := filepath.Join(dir, name)
		source, err := os.ReadFile(path)
		if err != nil {
			problems = append(problems, fmt.Errorf("read filter: %w", err))
			continue
		}
		filter, err := Compile(strings.TrimSuffix(name, extension), string(source))
		if err != nil {
			problems = append(problems, fmt.Errorf("invalid filter %s: %w", path, err))
			continue
		}
		filters = append(filters, filter)
	}
	if len(problems) > 0 {
		return nil, errors.Join(problems...)
	}
	if len(filters) == 0 {
		return nil, fmt.Errorf("no %s files in the filters folder %s", extension, dir)
	}
	return filters, nil
}

// Compile prepares one filter.
func Compile(name, source string) (*Filter, error) {
	query, err := gojq.Parse(source)
	if err != nil {
		var parseError *gojq.ParseError
		if errors.As(err, &parseError) {
			before := source[:min(parseError.Offset, len(source))]
			return nil, fmt.Errorf("line %d: %w", 1+strings.Count(before, "\n"), err)
		}
		return nil, err
	}
	// Without a module loader and an environment loader, the library gives
	// filters no access to files or variables.
	code, err := gojq.Compile(query)
	if err != nil {
		return nil, err
	}
	return &Filter{Name: name, code: code}, nil
}

// Decode reads one JSON value, keeping every number exactly as it was written.
// The error never contains any of the data.
func Decode(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		var syntax *json.SyntaxError
		if errors.As(err, &syntax) {
			return nil, fmt.Errorf("invalid JSON at byte %d", syntax.Offset)
		}
		return nil, errors.New("invalid JSON: it is empty or incomplete")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, fmt.Errorf("invalid JSON: more data after the first value, at byte %d", decoder.InputOffset())
	}
	return value, nil
}

// Error is the failure of a filter.
type Error struct {
	// Reason says what happened without any content of the message, so it can be
	// logged.
	Reason string
	// Timeout is true if the filter exceeded its time limit.
	Timeout bool
	// TooMuch is true if the filter exceeded the limits of its results.
	TooMuch bool
	cause   error
}

// Error returns the text of the jq library, which can contain parts of the
// message. Never log it: use Reason.
func (e *Error) Error() string {
	if e.cause == nil {
		return e.Reason
	}
	return e.cause.Error()
}

// Limits of one filter on one message. All of them are required.
type Limits struct {
	Time    time.Duration
	Results int // number of results
	Bytes   int // size of all the results together, as JSON
}

// Run runs the filter on a value from Decode and returns each result as JSON.
// No results and no error means that the filter is not interested in the value.
// If the filter fails, even after some results, Run returns only the error.
//
// The time limit covers all the results together, including their encoding. It is
// checked between the steps of the filter, so one very large step, such as
// sorting a huge array, finishes first. The filter is also stopped at the first
// result over the other limits, so an endless filter cannot use up the memory.
func (f *Filter) Run(input any, limits Limits) ([][]byte, *Error) {
	ctx, cancel := context.WithTimeout(context.Background(), limits.Time)
	defer cancel()

	var results [][]byte
	size := 0
	for iter := f.code.RunWithContext(ctx, input); ; {
		value, ok := iter.Next()
		if ctx.Err() != nil {
			return nil, &Error{Reason: fmt.Sprintf("the filter ran for longer than %s", limits.Time), Timeout: true}
		}
		if !ok {
			return results, nil
		}
		if err, failed := value.(error); failed {
			var halt *gojq.HaltError
			if errors.As(err, &halt) && halt.Value() == nil {
				return results, nil // "halt" ends the filter without an error
			}
			return nil, &Error{Reason: safeReason(err), cause: err}
		}
		if len(results) == limits.Results {
			return nil, &Error{Reason: fmt.Sprintf("the filter produced more than %d results", limits.Results), TooMuch: true}
		}
		// Encoded before continuing, so nothing the filter does later matters.
		result, err := gojq.Marshal(value)
		if err != nil {
			return nil, &Error{Reason: "a result could not be encoded as JSON", cause: err}
		}
		if size += len(result); size > limits.Bytes {
			return nil, &Error{Reason: fmt.Sprintf("the results of the filter are larger than %d bytes together", limits.Bytes), TooMuch: true}
		}
		results = append(results, result)
	}
}

// safeReason describes an error of the jq library by its type, because its text
// can contain parts of the message.
func safeReason(err error) string {
	var withValue gojq.ValueError
	if errors.As(err, &withValue) {
		return "the filter called error or halt_error"
	}
	return "jq error: " + strings.TrimPrefix(fmt.Sprintf("%T", err), "*gojq.")
}
