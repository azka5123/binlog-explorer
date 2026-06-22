package tui

import (
	"fmt"
	"time"
)

// parseTimeTUI parses a time string in common formats, using local timezone.
func parseTimeTUI(s string) (time.Time, error) {
	layouts := []string{
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
		"2006-01-02",
	}
	for _, l := range layouts {
		if t, err := time.ParseInLocation(l, s, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("use format: 2006-01-02 15:04:05")
}