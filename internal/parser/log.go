package parser

import (
	"log/slog"
	"sync"
	"time"
)

// At most this many failures are logged in each period.
const (
	maxFailureLogs   = 100
	failureLogPeriod = 10 * time.Second
)

// limitedLog writes a limited number of warnings in each period, and then how
// many it left out.
type limitedLog struct {
	logger *slog.Logger
	max    int
	period time.Duration

	mu      sync.Mutex
	started time.Time // start of the current period
	written int
	leftOut int
}

func newLimitedLog(logger *slog.Logger, max int, period time.Duration) *limitedLog {
	return &limitedLog{logger: logger, max: max, period: period}
}

func (l *limitedLog) warn(message string, attrs ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if time.Since(l.started) >= l.period {
		l.started, l.written = time.Now(), 0
	}
	if l.written < l.max {
		l.written++
		l.logger.Warn(message, attrs...)
		return
	}
	if l.leftOut == 0 {
		// Reported at the end of the period, even if nothing else fails.
		time.AfterFunc(l.period-time.Since(l.started), l.flush)
	}
	l.leftOut++
}

// flush logs how many warnings were left out since the last time.
func (l *limitedLog) flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.leftOut > 0 {
		l.logger.Warn("too many failed messages to log each one", "left_out", l.leftOut)
		l.leftOut = 0
	}
}
