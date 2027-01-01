// Package timing holds the times of a request, of the watch on a Host and of the
// end of a container that the config file sets, the times that follow from them
// and what must hold between them. It imports no other product package, so that
// every part that needs one of these times can use it.
package timing

import (
	"cmp"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Times are the values the config file sets, each a whole number of
// milliseconds. Settings gives the key of each.
type Times struct {
	// QueueTime is how long a request can wait for its execution to start.
	QueueTime time.Duration
	// RunTime is how long the JavaScript of one request runs in total.
	RunTime time.Duration
	// WaitTime is how long from its start a request has to be answered, its
	// waits included.
	WaitTime time.Duration
	// InitializeTime is how long the first run of a module takes at most.
	InitializeTime time.Duration

	// Of fetch(): the wait for the response to one request, for one get() of a
	// binding, and until an unused connection is closed.
	FetchResponseTime, FetchGetTime, FetchIdleTime time.Duration

	// ReadHeaderTimeout is how long the header of an HTTP request can take.
	ReadHeaderTimeout time.Duration
	// ResponseMargin and AnswerMargin are what is left, besides the time of a
	// request, before its HTTP answer is given up and before its Host is
	// suspected.
	ResponseMargin, AnswerMargin time.Duration

	// ControlAnswerTimeout is how long the answer to a command to a Host is
	// waited for.
	ControlAnswerTimeout time.Duration
	// CheckInterval is the time of the Manager's watch on a Host.
	CheckInterval time.Duration

	// ContainerEndTimeout is one step of proving that a container has ended.
	ContainerEndTimeout time.Duration
	// MaxWireDeadline is the latest entry deadline a Host is given, from now.
	MaxWireDeadline time.Duration
	// UndatedPriorityAfter and StatsPriorityAfter order the Host's answers.
	UndatedPriorityAfter, StatsPriorityAfter time.Duration
}

// The keys of the config file.
const (
	queueTime            = "request.queue_time"
	runTime              = "request.run_time"
	waitTime             = "request.wait_time"
	initializeTime       = "container.initialize_time"
	fetchResponseTime    = "fetch.response_time"
	fetchGetTime         = "fetch.get_time"
	fetchIdleTime        = "fetch.idle_time"
	readHeaderTimeout    = "http.read_header_timeout"
	responseMargin       = "http.response_margin"
	answerMargin         = "host.answer_margin"
	controlAnswerTimeout = "host.control_answer_timeout"
	checkInterval        = "host.check_interval"
	containerEndTimeout  = "manager.container_end_timeout"
	maxWireDeadline      = "manager.max_wire_deadline"
	undatedPriorityAfter = "transport.undated_priority_after"
	statsPriorityAfter   = "transport.stats_priority_after"
)

// Setting is one of the values of Times.
type Setting struct {
	// Name is its key in the config file, "object.key".
	Name string
	// Of is where t keeps it.
	Of func(t *Times) *time.Duration
}

// Settings are all the values of Times.
var Settings = [...]Setting{
	{queueTime, func(t *Times) *time.Duration { return &t.QueueTime }},
	{runTime, func(t *Times) *time.Duration { return &t.RunTime }},
	{waitTime, func(t *Times) *time.Duration { return &t.WaitTime }},
	{initializeTime, func(t *Times) *time.Duration { return &t.InitializeTime }},
	{fetchResponseTime, func(t *Times) *time.Duration { return &t.FetchResponseTime }},
	{fetchGetTime, func(t *Times) *time.Duration { return &t.FetchGetTime }},
	{fetchIdleTime, func(t *Times) *time.Duration { return &t.FetchIdleTime }},
	{readHeaderTimeout, func(t *Times) *time.Duration { return &t.ReadHeaderTimeout }},
	{responseMargin, func(t *Times) *time.Duration { return &t.ResponseMargin }},
	{answerMargin, func(t *Times) *time.Duration { return &t.AnswerMargin }},
	{controlAnswerTimeout, func(t *Times) *time.Duration { return &t.ControlAnswerTimeout }},
	{checkInterval, func(t *Times) *time.Duration { return &t.CheckInterval }},
	{containerEndTimeout, func(t *Times) *time.Duration { return &t.ContainerEndTimeout }},
	{maxWireDeadline, func(t *Times) *time.Duration { return &t.MaxWireDeadline }},
	{undatedPriorityAfter, func(t *Times) *time.Duration { return &t.UndatedPriorityAfter }},
	{statsPriorityAfter, func(t *Times) *time.Duration { return &t.StatsPriorityAfter }},
}

// Default are the times where the config file writes none.
func Default() Times {
	return Times{
		QueueTime:            4 * time.Second,
		RunTime:              time.Second,
		WaitTime:             30 * time.Second,
		InitializeTime:       time.Second,
		FetchGetTime:         10 * time.Second,
		FetchIdleTime:        5 * time.Second,
		ReadHeaderTimeout:    10 * time.Second,
		ResponseMargin:       3 * time.Second,
		AnswerMargin:         8 * time.Second,
		CheckInterval:        10 * time.Second,
		ContainerEndTimeout:  time.Minute,
		MaxWireDeadline:      30 * time.Second,
		UndatedPriorityAfter: time.Second,
		StatsPriorityAfter:   250 * time.Millisecond,
	}.following()
}

// following is t with the two values whose default follows others set to what
// those of t give: fetch.response_time and host.control_answer_timeout.
func (t Times) following() Times {
	t.FetchResponseTime = t.WaitTime
	t.ControlAnswerTimeout = t.LeastControlAnswerTimeout()
	return t
}

// Written are the values a config file writes, in the order of Settings, nil
// where it writes none.
type Written [len(Settings)]*time.Duration

// With are the times in force where a config file writes written.
func With(written Written) Times {
	put := func(t *Times) {
		for index, value := range written {
			if value != nil {
				*Settings[index].Of(t) = *value
			}
		}
	}
	// What follows others is taken from them as written, then what is written
	// of it goes in again.
	t := Default()
	put(&t)
	t = t.following()
	put(&t)
	return t
}

// Changed names the values of t that are not at their defaults beside the others
// of t, in the order of Settings.
func (t Times) Changed() []string {
	byDefault, follows := Default(), t.following()
	byDefault.FetchResponseTime, byDefault.ControlAnswerTimeout = follows.FetchResponseTime, follows.ControlAnswerTimeout
	var names []string
	for _, setting := range Settings {
		if *setting.Of(&t) != *setting.Of(&byDefault) {
			names = append(names, setting.Name)
		}
	}
	return names
}

// Lateness is how much later than its time the answer of a request can come.
func (t Times) Lateness() time.Duration {
	return t.RunTime + max(t.RunTime, t.InitializeTime)
}

// EntryDeadline is how long from its arrival a request has to start and to run.
func (t Times) EntryDeadline() time.Duration {
	return t.QueueTime + t.RunTime
}

// HTTPAnswerTime is how long the answer to an HTTP request is waited for.
func (t Times) HTTPAnswerTime() time.Duration {
	return t.EntryDeadline() + t.WaitTime + t.Lateness() + t.ResponseMargin
}

// LeastControlAnswerTimeout is the default of ControlAnswerTimeout and the least
// it can be.
func (t Times) LeastControlAnswerTimeout() time.Duration {
	return max(20*t.Lateness(), t.MaxWireDeadline+t.CheckInterval)
}

// AnswerGrace is how long a request that can wait may stay unanswered before its
// Host is suspected.
func (t Times) AnswerGrace() time.Duration {
	return max(t.WaitTime+t.Lateness()+t.AnswerMargin, t.ControlAnswerTimeout)
}

// WaitingTermDeadline is how long the end of a task whose requests can wait has
// from its TERM.
func (t Times) WaitingTermDeadline() time.Duration {
	return max(t.ContainerEndTimeout, t.EntryDeadline()+t.WaitTime+t.Lateness()+t.AnswerMargin)
}

// HostArgument is the value of a Host's --times: the times the Host runs by,
// worked out from t, each a whole number of milliseconds, separated by commas.
// The Host reads them by their places (host/src/adapters/settings/times.rs), under the names
// below. t has passed Check.
func (t Times) HostArgument() string {
	times := [...]time.Duration{
		t.EntryDeadline(),      // entry_deadline
		t.RunTime,              // run_time
		t.WaitTime,             // wait_time
		t.InitializeTime,       // initialize_time
		t.HTTPAnswerTime(),     // http_answer_time
		t.ReadHeaderTimeout,    // read_header_timeout
		t.FetchResponseTime,    // fetch_response_time
		t.FetchGetTime,         // fetch_get_time
		t.FetchIdleTime,        // fetch_idle_time
		t.UndatedPriorityAfter, // undated_priority_after
		t.StatsPriorityAfter,   // stats_priority_after
	}
	written := make([]string, len(times))
	for index, value := range times {
		written[index] = strconv.FormatInt(value.Milliseconds(), 10)
	}
	return strings.Join(written, ",")
}

// A time is passed on as 32 bits of milliseconds.
const (
	least = time.Millisecond
	most  = math.MaxUint32 * time.Millisecond
)

// CheckValue refuses a time that no value of Times, nor one that follows from
// them, can be.
func CheckValue(value time.Duration) error {
	if value < least || value > most || value%time.Millisecond != 0 {
		return outOfRange(value.String())
	}
	return nil
}

func outOfRange(written string) error {
	return fmt.Errorf("want %d to %d milliseconds, in whole milliseconds, not %s", least.Milliseconds(), most.Milliseconds(), written)
}

// WantText says what Parse reads.
const WantText = `want a time in a string, such as "30s" or "500ms"`

// The units Parse reads, those of time.ParseDuration, in nanoseconds.
var units = map[string]time.Duration{
	"ns": time.Nanosecond,
	"us": time.Microsecond,
	"µs": time.Microsecond, // U+00B5, the micro sign
	"μs": time.Microsecond, // U+03BC, the Greek letter mu
	"ms": time.Millisecond,
	"s":  time.Second,
	"m":  time.Minute,
	"h":  time.Hour,
}

// Parse reads a time as the config file writes it, in every form that
// time.ParseDuration takes, such as "1m30s", "1.5s" or "+.5m". It judges the
// exact value of what is written: nothing is rounded and no sum wraps around.
// What CheckValue would refuse of that value is refused.
func Parse(text string) (time.Duration, error) {
	malformed := fmt.Errorf("%s, not %q", WantText, text)
	refused := outOfRange(fmt.Sprintf("%q", text))
	rest, negative := strings.CutPrefix(text, "-")
	if !negative {
		rest = strings.TrimPrefix(rest, "+")
	}
	// "0" alone needs no unit.
	if rest == "0" {
		return 0, refused
	}
	// In nanoseconds.
	var terms []*big.Rat
	for {
		whole, after := leadingDigits(rest)
		var fraction string
		if tail, found := strings.CutPrefix(after, "."); found {
			fraction, after = leadingDigits(tail)
		}
		end := strings.IndexAny(after, "0123456789.")
		if end < 0 {
			end = len(after)
		}
		unit, known := units[after[:end]]
		// Of digits alone, SetString fails only when there are none.
		number, digits := new(big.Int).SetString(whole+fraction, 10)
		if !digits || !known {
			return 0, malformed
		}
		scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(len(fraction))), nil)
		terms = append(terms, new(big.Rat).SetFrac(number.Mul(number, big.NewInt(int64(unit))), scale))
		if rest = after[end:]; rest == "" {
			break
		}
	}
	// Added in pairs, so that a long term is not reduced again with each of all
	// the others.
	for len(terms) > 1 {
		sums := terms[:0]
		for index := 0; index+1 < len(terms); index += 2 {
			sums = append(sums, terms[index].Add(terms[index], terms[index+1]))
		}
		if len(terms)%2 == 1 {
			sums = append(sums, terms[len(terms)-1])
		}
		terms = sums
	}
	milliseconds := terms[0].Quo(terms[0], big.NewRat(int64(time.Millisecond), 1))
	count := milliseconds.Num()
	if negative || !milliseconds.IsInt() || !count.IsInt64() ||
		count.Int64() < least.Milliseconds() || count.Int64() > most.Milliseconds() {
		return 0, refused
	}
	return time.Duration(count.Int64()) * time.Millisecond, nil
}

// leadingDigits cuts s after the digits it starts with.
func leadingDigits(s string) (digits, rest string) {
	rest = strings.TrimLeft(s, "0123456789")
	return s[:len(s)-len(rest)], rest
}

// Error is a refusal of Times. Setting is the key it is about.
type Error struct {
	Setting string
	cause   error
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %v", e.Setting, e.cause) }
func (e *Error) Unwrap() error { return e.cause }

func refuse(setting, format string, arguments ...any) error {
	return &Error{Setting: setting, cause: fmt.Errorf(format, arguments...)}
}

// term is one value a formula is made of.
type term struct {
	name  string
	value time.Duration
}

// checkFormula judges the value a formula gives from terms. A refusal is about
// the largest of them.
func checkFormula(what string, value time.Duration, terms ...term) error {
	err := CheckValue(value)
	if err == nil {
		return nil
	}
	largest := slices.MaxFunc(terms, func(a, b term) int { return cmp.Compare(a.value, b.value) })
	written := make([]string, len(terms))
	for index, t := range terms {
		written[index] = fmt.Sprintf("%s %s", t.name, t.value)
	}
	return refuse(largest.name, "%s, which follows from %s: %w", what, strings.Join(written, ", "), err)
}

// Check refuses times that are out of range, themselves or in what follows from
// them, or that do not go together. The sums are of values already in range, so
// none of them passes what a time.Duration holds.
func (t Times) Check() error {
	for _, setting := range Settings {
		// ControlAnswerTimeout has a formula as its default: judged below.
		if setting.Name == controlAnswerTimeout {
			continue
		}
		if err := CheckValue(*setting.Of(&t)); err != nil {
			return &Error{Setting: setting.Name, cause: err}
		}
	}
	queue, run := term{queueTime, t.QueueTime}, term{runTime, t.RunTime}
	wait, initialize := term{waitTime, t.WaitTime}, term{initializeTime, t.InitializeTime}
	if err := checkFormula("the entry deadline", t.EntryDeadline(), queue, run); err != nil {
		return err
	}
	if err := checkFormula("the time an HTTP answer is waited for", t.HTTPAnswerTime(),
		queue, run, wait, initialize, term{responseMargin, t.ResponseMargin}); err != nil {
		return err
	}
	// Of the two sides of its formula, the one that gives the value is named.
	control := []term{{maxWireDeadline, t.MaxWireDeadline}, {checkInterval, t.CheckInterval}}
	if 20*t.Lateness() > t.MaxWireDeadline+t.CheckInterval {
		control = []term{run, initialize}
	}
	if err := checkFormula("the least "+controlAnswerTimeout, t.LeastControlAnswerTimeout(), control...); err != nil {
		return err
	}
	if err := CheckValue(t.ControlAnswerTimeout); err != nil {
		return &Error{Setting: controlAnswerTimeout, cause: err}
	}
	// The other side of each of the two formulas below is a value in range.
	answer := term{answerMargin, t.AnswerMargin}
	if err := checkFormula("the time until a Host is suspected", t.AnswerGrace(), run, wait, initialize, answer); err != nil {
		return err
	}
	if err := checkFormula("the time a waiting task has from its TERM", t.WaitingTermDeadline(),
		queue, run, wait, initialize, answer); err != nil {
		return err
	}
	return t.checkRelations()
}

// checkRelations judges how values in range go together.
func (t Times) checkRelations() error {
	if t.RunTime > t.WaitTime {
		return refuse(runTime, "%s is more than %s, %s", t.RunTime, waitTime, t.WaitTime)
	}
	if t.EntryDeadline() > t.MaxWireDeadline {
		return refuse(queueTime, "with %s it is %s, more than %s, %s", runTime, t.EntryDeadline(), maxWireDeadline, t.MaxWireDeadline)
	}
	if t.InitializeTime > t.MaxWireDeadline {
		return refuse(initializeTime, "%s is more than %s, %s", t.InitializeTime, maxWireDeadline, t.MaxWireDeadline)
	}
	if lower := t.LeastControlAnswerTimeout(); t.ControlAnswerTimeout < lower {
		return refuse(controlAnswerTimeout, "%s is less than %s, the larger of 20 x (%s + the larger of %s and %s) and %s + %s",
			t.ControlAnswerTimeout, lower, runTime, runTime, initializeTime, maxWireDeadline, checkInterval)
	}
	// The retries that have fixed intervals wait up to a second.
	if t.CheckInterval < time.Second {
		return refuse(checkInterval, "%s is less than 1s", t.CheckInterval)
	}
	if t.StatsPriorityAfter > t.UndatedPriorityAfter {
		return refuse(statsPriorityAfter, "%s is more than %s, %s", t.StatsPriorityAfter, undatedPriorityAfter, t.UndatedPriorityAfter)
	}
	if t.UndatedPriorityAfter >= t.ControlAnswerTimeout {
		return refuse(undatedPriorityAfter, "%s must be less than %s, %s", t.UndatedPriorityAfter, controlAnswerTimeout, t.ControlAnswerTimeout)
	}
	if least := t.Lateness() + time.Second; t.ContainerEndTimeout <= least {
		return refuse(containerEndTimeout, "%s is not more than %s, which is %s + the larger of %s and %s + 1s",
			t.ContainerEndTimeout, least, runTime, runTime, initializeTime)
	}
	// A request is over before a longer wait for one of its fetches would be.
	for _, fetch := range []term{{fetchResponseTime, t.FetchResponseTime}, {fetchGetTime, t.FetchGetTime}} {
		if fetch.value > t.WaitTime {
			return refuse(fetch.name, "%s is more than %s, %s", fetch.value, waitTime, t.WaitTime)
		}
	}
	return nil
}
