package timezone

import (
	"errors"
	"regexp"
	"strings"
	"time"
)

var cutoffLayouts = func() []string {
	var layouts []string
	for _, date := range []string{time.DateOnly, "2006.01.02"} {
		layouts = append(layouts, date)
		for _, sep := range []string{"T", " "} {
			for _, zone := range []string{"", "Z07:00", "Z0700"} {
				layouts = append(layouts, date+sep+time.TimeOnly+zone)
			}
		}
	}
	return layouts
}()

var spacedOffset = regexp.MustCompile(` [0-9]{2}:?[0-9]{2}$`)

// time.Parse otherwise normalizes +24:00 and +08:60, and truncates
// fractions longer than nanoseconds.
var invalidCutoff = regexp.MustCompile(`(?:[+-](?:2[4-9]|[3-9][0-9]):?[0-9]{2}|[+-][0-9]{2}:?[6-9][0-9])$|[.,][0-9]{10}`)

// ParseCutoff converts an explicit civil date or timestamp to Beijing time.
// Bare dates mean midnight. Keep fractional seconds until a layout decides
// its storage precision. Accept the space produced by URL decoding a plus.
func ParseCutoff(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if at := spacedOffset.FindStringIndex(value); at != nil {
		value = value[:at[0]] + "+" + value[at[0]+1:]
	}
	if invalidCutoff.MatchString(value) {
		return time.Time{}, errors.New("invalid time zone offset or fractional precision")
	}
	for _, layout := range cutoffLayouts {
		if parsed, err := time.ParseInLocation(layout, value, Beijing); err == nil {
			return parsed.In(Beijing), nil
		}
	}
	return time.Time{}, errors.New("expected a date or a timestamp with seconds and an optional time zone")
}
