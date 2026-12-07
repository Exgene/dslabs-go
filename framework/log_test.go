package framework

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestLogfUsesFrameworkLevels(t *testing.T) {
	var buf bytes.Buffer
	old := Logger()
	t.Cleanup(func() { SetLogger(old) })
	SetLogger(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level:       LevelFiner.SlogLevel(),
		ReplaceAttr: nameLevels,
	})))

	Logf(LevelSevere, "bad %d", 1)
	Logf(LevelFiner, "detail")
	Logf(LevelFinest, "hidden")

	out := buf.String()
	for _, want := range []string{"level=SEVERE", `msg="bad 1"`, "level=FINER", "msg=detail"} {
		if !strings.Contains(out, want) {
			t.Errorf("log output missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "hidden") {
		t.Errorf("FINEST message logged at FINER level:\n%s", out)
	}
	if !LogEnabled(LevelFiner) || LogEnabled(LevelFinest) {
		t.Error("LogEnabled disagrees with the logger's level")
	}
}

func TestParseLevel(t *testing.T) {
	if parseLevel("finest") != LevelFinest || parseLevel("bogus") != LevelWarning {
		t.Error("parseLevel")
	}
}
