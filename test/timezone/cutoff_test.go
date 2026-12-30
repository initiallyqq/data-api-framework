package timezone_test

import (
	"testing"
	"time"

	"github.com/initiallyqq/data-api-framework/timezone"
)

func TestBeijingCutoff(t *testing.T) {
	for input, want := range map[string]string{
		"1988.07.01":                     "1988-07-01T00:00:00+08:00",
		"2026-01-01T16:00:00.123456789Z": "2026-01-02T00:00:00.123456789+08:00",
		"2026.01.02 00:00:00 0800":       "2026-01-02T00:00:00+08:00",
		"2026-01-02T00:00:00+08:00":      "2026-01-02T00:00:00+08:00",
	} {
		got, err := timezone.ParseCutoff(input)
		if err != nil || got.Format(time.RFC3339Nano) != want {
			t.Fatal(input, got, err)
		}
	}
	for _, input := range []string{"", "2026-02-29", "2026-01-20T12:30", "2026-01-02T00:00:00+24:00", "2026-01-02T00:00:00-0860", "2026-01-02T00:00:00.1234567891Z"} {
		if _, err := timezone.ParseCutoff(input); err == nil {
			t.Fatal(input)
		}
	}
}
