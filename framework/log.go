package framework

import (
	"fmt"
	"log"
	"os"
	"strings"
)

// Level is a logging level, mirroring java.util.logging levels used by the
// original framework.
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

var (
	logLevel = parseLevel(os.Getenv("DSLABS_LOG_LEVEL"))
	logger   = log.New(os.Stderr, "", log.LstdFlags|log.Lmicroseconds)
	levels   = []string{"SEVERE", "WARNING", "INFO", "FINE", "FINER", "FINEST"}
)

func parseLevel(s string) Level {
	for i, l := range levels {
		if strings.EqualFold(s, l) {
			return Level(i)
		}
	}
	return LevelWarning
}

// LogEnabled reports whether messages at the given level are printed. The
// level is set with the DSLABS_LOG_LEVEL environment variable (default
// WARNING).
func LogEnabled(level Level) bool { return level <= logLevel }

// Logf logs a message at the given level.
func Logf(level Level, format string, args ...any) {
	if !LogEnabled(level) {
		return
	}
	logger.Output(2, fmt.Sprintf("[%-7s] ", levels[level])+fmt.Sprintf(format, args...))
}
