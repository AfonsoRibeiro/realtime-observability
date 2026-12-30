package jq

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// testLimits are never reached, unless a test wants it to.
var testLimits = Limits{Time: 5 * time.Second, Results: 1000, Bytes: 1 << 20}

func writeFilters(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func names(filters []*Filter) string {
	var names []string
	for _, f := range filters {
		names = append(names, f.Name)
	}
	return strings.Join(names, " ")
}

func compile(t *testing.T, source string) *Filter {
	t.Helper()
	filter, err := Compile("example", source)
	if err != nil {
		t.Fatal(err)
	}
	return filter
}

func decode(t *testing.T, data string) any {
	t.Helper()
	value, err := Decode([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func text(results [][]byte) string {
	var lines []string
	for _, result := range results {
		lines = append(lines, string(result))
	}
	return strings.Join(lines, "\n")
}

func TestLoadInNameOrder(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeFilters(t, dir, map[string]string{
		"b.jq": ".b", "a.jq": "# a comment\n.a", "c.JQ": "not a filter (", "notes.txt": "(", ".hidden.jq": "(",
	})
	filters, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(filters); got != "a b" {
		t.Errorf("got %q", got)
	}
}

// Kubernetes mounts a ConfigMap as links to a hidden folder, which it replaces
// when the content changes.
func TestLoadFromAConfigMap(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	version := "..2026_01_02_03_04_05.123456789"
	if err := os.Mkdir(filepath.Join(dir, version), 0o700); err != nil {
		t.Fatal(err)
	}
	writeFilters(t, filepath.Join(dir, version), map[string]string{"first.jq": ".a", "second.jq": ".b"})
	for link, target := range map[string]string{
		"..data": version, "first.jq": "..data/first.jq", "second.jq": "..data/second.jq",
	} {
		if err := os.Symlink(target, filepath.Join(dir, link)); err != nil {
			t.Fatal(err)
		}
	}
	filters, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(filters); got != "first second" {
		t.Errorf("got %q", got)
	}
}

func TestLoadNamesWhatIsWrong(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if _, err := Load(dir); err == nil || !strings.Contains(err.Error(), dir) {
		t.Errorf("empty folder: got %v", err)
	}
	missing := filepath.Join(dir, "missing")
	if _, err := Load(missing); err == nil || !strings.Contains(err.Error(), missing) {
		t.Errorf("missing folder: got %v", err)
	}
	writeFilters(t, dir, map[string]string{"good.jq": ".", "syntax.jq": ".a\n| (", "unknown.jq": "no_such_function"})
	if err := os.Symlink("nowhere", filepath.Join(dir, "broken-link.jq")); err != nil {
		t.Fatal(err)
	}
	_, err := Load(dir)
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"syntax.jq: line 2", "unknown.jq", "no_such_function", "broken-link.jq"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in:\n%v", want, err)
		}
	}
}

func TestFiltersCannotReadTheirSurroundings(t *testing.T) {
	t.Setenv("EXAMPLE_VARIABLE", "do-not-show-me")
	dir := t.TempDir()
	writeFilters(t, dir, map[string]string{"module.jq": "def f: 1;", "data.json": "1"})
	t.Chdir(dir)

	for _, source := range []string{"env", "$ENV", "env.EXAMPLE_VARIABLE", "$ENV.EXAMPLE_VARIABLE"} {
		results, err := compile(t, source).Run(nil, testLimits)
		if err != nil {
			t.Errorf("%s: %v", source, err)
		}
		if got := text(results); got != "{}" && got != "null" {
			t.Errorf("%s: got %s", source, got)
		}
	}
	for _, source := range []string{
		`import "module" as m; m::f`, `include "module"; f`, `import "data" as $d; $d`, `input`, `inputs`, `"module" | modulemeta`,
	} {
		filter, err := Compile("example", source)
		if err != nil {
			continue
		}
		if results, err := filter.Run(nil, testLimits); err == nil {
			t.Errorf("%s: got %s", source, text(results))
		}
	}
}

func TestResults(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, filter, input, want string }{
		{"one", `{name: .a}`, `{"a":"<é>"}`, `{"name":"<é>"}`},
		{"several", `.items[]`, `{"items":[1,"two",null]}`, "1\n\"two\"\nnull"},
		{"none", `select(.a == 2)`, `{"a":1}`, ""},
		{"empty", `empty`, `{}`, ""},
		{"caught error", `try error("x") catch "caught"`, `{}`, `"caught"`},
		{"halt", `1, halt, 2`, `{}`, "1"},
		{"standard test function", `select(.a | test("^x+$"))`, `{"a":"xxx"}`, `{"a":"xxx"}`},
		{"large number", `.`, `{"id":9007199254740993}`, `{"id":9007199254740993}`},
		{"larger than 64 bits", `{id, again: .id}`, `{"id":123456789012345678901234567890}`,
			`{"again":123456789012345678901234567890,"id":123456789012345678901234567890}`},
		{"arithmetic on a large number", `.id + 1`, `{"id":9223372036854775807}`, `9223372036854775808`},
		{"negative", `-.id`, `{"id":9007199254740993}`, `-9007199254740993`},
		{"decimals", `.`, `[0.1234567890123456789,1.0,1e1000]`, `[0.1234567890123456789,1.0,1e1000]`},
		{"number to text", `.id | tostring`, `{"id":9007199254740993}`, `"9007199254740993"`},
		{"text to number", `.id | tonumber`, `{"id":"9007199254740993"}`, `9007199254740993`},
		{"comparison", `.a == .b`, `{"a":9007199254740993,"b":9007199254740992}`, `false`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			results, err := compile(t, tt.filter).Run(decode(t, tt.input), testLimits)
			if err != nil {
				t.Fatal(err)
			}
			if got := text(results); got != tt.want {
				t.Errorf("got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestFailures(t *testing.T) {
	t.Parallel()
	const content = "do-not-show-me"
	input := decode(t, `{"a":"`+content+`"}`)
	for _, tt := range []struct{ filter, reason string }{
		{`error(.a)`, "the filter called error or halt_error"},
		{`error`, "the filter called error or halt_error"},
		{`error(null)`, "the filter called error or halt_error"},
		{`.a | halt_error`, "the filter called error or halt_error"},
		{`1, 2, error("late")`, "the filter called error or halt_error"},
		{`.a | keys`, "jq error: func0TypeError"},
		{`.a[]`, "jq error: iteratorError"},
		{`.a - 1`, "jq error: binopTypeError"},
		{`.a | tonumber`, "jq error: "},
		{`.a | fromjson`, "jq error: "},
		{`"x" | test("(" + "do-not-show-me")`, "jq error: "},
		{`{(.a): 1} | .[.a | keys]`, "jq error: "},
	} {
		results, failure := compile(t, tt.filter).Run(input, testLimits)
		if failure == nil || results != nil {
			t.Errorf("%s: got %q and error %v", tt.filter, results, failure)
			continue
		}
		if !strings.HasPrefix(failure.Reason, tt.reason) || strings.Contains(failure.Reason, content) || failure.Timeout {
			t.Errorf("%s: got %+v, want %q", tt.filter, failure, tt.reason)
		}
	}
	if _, failure := compile(t, `error(.a)`).Run(input, testLimits); !strings.Contains(failure.Error(), content) {
		t.Errorf("the full text was lost: %v", failure)
	}
}

func TestTimeLimit(t *testing.T) {
	t.Parallel()
	for _, source := range []string{
		`def f: f; f`,                          // never produces anything
		`last(repeat(1))`,                      // produces nothing outside
		`repeat("x")`,                          // never stops producing
		`range(infinite)`,                      // the same, inside the library
		`[limit(3; repeat(1))], (def f: f; f)`, // fails after a result
		`try (def f: f; f) catch 1`,            // cannot be caught
	} {
		t.Run(source, func(t *testing.T) {
			t.Parallel()
			start := time.Now()
			results, err := compile(t, source).Run(nil, Limits{Time: 50 * time.Millisecond, Results: math.MaxInt, Bytes: math.MaxInt})
			if err == nil || !err.Timeout || results != nil {
				t.Fatalf("got %d results and error %v", len(results), err)
			}
			if !strings.Contains(err.Reason, "50ms") {
				t.Errorf("got %q", err.Reason)
			}
			if took := time.Since(start); took > 2*time.Second {
				t.Errorf("stopped after %s", took)
			}
		})
	}
}

func TestResultLimits(t *testing.T) {
	t.Parallel()
	limits := Limits{Time: testLimits.Time, Results: 3, Bytes: 10}
	for _, tt := range []struct {
		filter, want string // results or reason
		fails        bool
	}{
		{`range(3)`, "0\n1\n2", false},
		{`range(4)`, "more than 3 results", true},
		{`repeat("x")`, "more than 3 results", true},
		{`"12345678"`, `"12345678"`, false},
		{`"123", "456"`, "\"123\"\n\"456\"", false},
		{`"123", "4567"`, "larger than 10 bytes", true},
		{`"123456789"`, "larger than 10 bytes", true},
	} {
		results, err := compile(t, tt.filter).Run(nil, limits)
		if !tt.fails {
			if err != nil || text(results) != tt.want {
				t.Errorf("%s: got %s and error %v", tt.filter, text(results), err)
			}
			continue
		}
		if err == nil || !err.TooMuch || err.Timeout || results != nil || !strings.Contains(err.Reason, tt.want) {
			t.Errorf("%s: got %q and error %+v", tt.filter, results, err)
		}
	}
}

func TestInvalidJSON(t *testing.T) {
	t.Parallel()
	for _, data := range []string{"", " ", "{", `{"a":Z}`, "Z", `{} Z`, `{}{}`, `{"a":1}]`, `"\Z"`, "NaN"} {
		_, err := Decode([]byte(data))
		if err == nil {
			t.Errorf("%q was accepted", data)
		} else if strings.Contains(err.Error(), "Z") {
			t.Errorf("%q: the error shows the content: %v", data, err)
		}
	}
	if _, err := Decode([]byte(" {\"a\": 1}\n ")); err != nil {
		t.Error(err)
	}
}

// Filters that change data run at the same time on the same decoded value. The
// race detector reports any write to it.
func TestFiltersDoNotAffectEachOther(t *testing.T) {
	t.Parallel()
	const data = `{"items":[3,1,2],"nested":{"a":{"b":1}},"paths":[["nested"],["items",0]]}`
	input := decode(t, data)
	var wg sync.WaitGroup
	for _, source := range []string{
		`.nested.a.b = 2`, `.nested.a |= (.c = 1 | del(.b))`, `del(.nested, .items[0])`, `.items |= sort`,
		`.items += [4]`, `.items[0:1] += [9]`, `.items[1:] = []`, `. * {nested: {a: 5}}`, `delpaths(.paths)`,
		`.items[] |= empty`, `with_entries(.value = 1)`, `reduce range(9) as $i (.; .items[$i] = $i)`, `walk(1)`,
	} {
		filter := compile(t, source)
		for range 4 {
			wg.Go(func() {
				for range 50 {
					if _, err := filter.Run(input, testLimits); err != nil {
						t.Errorf("%s: %v", source, err)
					}
				}
			})
		}
	}
	wg.Wait()
	results, err := compile(t, ".").Run(input, testLimits)
	if err != nil {
		t.Fatal(err)
	}
	if got := text(results); got != data {
		t.Errorf("the input changed to %s", got)
	}
}
