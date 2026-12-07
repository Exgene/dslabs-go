package framework

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
)

// Level is a logging level, mirroring the java.util.logging levels used by
// the original framework. Levels map onto log/slog levels: SEVERE is
// slog.LevelError, WARNING is slog.LevelWarn, INFO is slog.LevelInfo, and
// FINE, FINER and FINEST are successively more verbose debug levels.
type Level int

// Logging levels, from most to least severe.
const (
	LevelSevere Level = iota
	LevelWarning
	LevelInfo
	LevelFine
	LevelFiner
	LevelFinest
)

var levelNames = []string{"SEVERE", "WARNING", "INFO", "FINE", "FINER", "FINEST"}

var slogLevels = []slog.Level{slog.LevelError, slog.LevelWarn, slog.LevelInfo, slog.LevelDebug, slog.LevelDebug - 2, slog.LevelDebug - 4}

func (l Level) String() string {
	if l < LevelSevere || l > LevelFinest {
		return fmt.Sprintf("Level(%d)", int(l))
	}
	return levelNames[l]
}

// SlogLevel returns the log/slog level corresponding to l.
func (l Level) SlogLevel() slog.Level { return slogLevels[min(max(l, LevelSevere), LevelFinest)] }

func parseLevel(s string) Level {
	for i, name := range levelNames {
		if strings.EqualFold(s, name) {
			return Level(i)
		}
	}
	return LevelWarning
}

// nameLevels renders slog levels with the framework's level names.
func nameLevels(_ []string, a slog.Attr) slog.Attr {
	if a.Key != slog.LevelKey {
		return a
	}
	lvl, ok := a.Value.Any().(slog.Level)
	if !ok {
		return a
	}
	for i := len(slogLevels) - 1; i >= 0; i-- {
		if lvl <= slogLevels[i] {
			return slog.String(slog.LevelKey, levelNames[i])
		}
	}
	return slog.String(slog.LevelKey, levelNames[LevelSevere])
}

var logger atomic.Pointer[slog.Logger]

func init() {
	h := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level:       parseLevel(os.Getenv("DSLABS_LOG_LEVEL")).SlogLevel(),
		ReplaceAttr: nameLevels,
	})
	logger.Store(slog.New(h))
}

// Logger returns the framework's structured logger. Its level is set with
// the DSLABS_LOG_LEVEL environment variable (default WARNING). Nodes may
// use it directly, e.g.
//
//	framework.Logger().Debug("elected leader", "node", n.Address(), "ballot", b)
func Logger() *slog.Logger { return logger.Load() }

// SetLogger replaces the framework's logger (for example to change the
// handler or output). It is safe to call concurrently with logging.
func SetLogger(l *slog.Logger) { logger.Store(l) }

// LogEnabled reports whether messages at the given level are printed.
func LogEnabled(level Level) bool {
	return Logger().Enabled(context.Background(), level.SlogLevel())
}

// Logf logs a printf-style message at the given level.
func Logf(level Level, format string, args ...any) {
	l := Logger()
	if !l.Enabled(context.Background(), level.SlogLevel()) {
		return
	}
	l.Log(context.Background(), level.SlogLevel(), fmt.Sprintf(format, args...))
}
