package rociadb

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// newYear2024 is 2024-01-01T00:00:00Z in seconds since the Unix epoch.
const newYear2024 int64 = 1_704_067_200

// instantOf parses raw and returns (seconds, nanos), after asserting that
// UnixNanos and Time name the same instant.
func instantOf(t *testing.T, raw string) (int64, uint32) {
	t.Helper()
	seconds, nanos, _, problem := parseRFC3339(raw)
	if problem != "" {
		t.Fatalf("%q must parse: %s", raw, problem)
	}
	ts := FileTimestamp{raw: raw}
	tm, err := ts.Time()
	if err != nil {
		t.Fatalf("Time(%q): %v", raw, err)
	}
	if tm.Unix() != seconds || uint32(tm.Nanosecond()) != nanos {
		t.Fatalf("Time(%q) = %v, want %d.%09d", raw, tm, seconds, nanos)
	}
	if n, ok := unixNanos(seconds, nanos); ok {
		got, err := ts.UnixNanos()
		if err != nil {
			t.Fatalf("UnixNanos(%q): %v", raw, err)
		}
		if got != n || got != tm.UnixNano() {
			t.Fatalf("UnixNanos(%q) = %d, want %d (Time says %d)", raw, got, n, tm.UnixNano())
		}
	}
	return seconds, nanos
}

func unixSecondsOf(t *testing.T, raw string) int64 {
	t.Helper()
	s, n := instantOf(t, raw)
	if n != 0 {
		t.Fatalf("%q carries no fractional seconds, got %d", raw, n)
	}
	return s
}

// rejection returns the message of the error raw produces, after asserting
// it is the documented KindDecode from both accessors.
func rejection(t *testing.T, raw string) string {
	t.Helper()
	ts := FileTimestamp{raw: raw}
	tm, err := ts.Time()
	if err == nil {
		t.Fatalf("%q must not parse, got %v", raw, tm)
	}
	var e *Error
	if !errors.As(err, &e) || e.Kind != KindDecode || e.Message != "file timestamp" {
		t.Fatalf("%q: want KindDecode \"file timestamp\", got %#v", raw, err)
	}
	if _, ok := e.Code(); ok {
		t.Fatalf("a timestamp error is not a status: %v", err)
	}
	if _, err := ts.UnixNanos(); err == nil {
		t.Fatalf("UnixNanos must reject %q as Time does", raw)
	}
	return err.Error()
}

func wantContains(t *testing.T, s, sub string) {
	t.Helper()
	if !strings.Contains(s, sub) {
		t.Fatalf("%q does not contain %q", s, sub)
	}
}

func TestFileTimestampParsing(t *testing.T) {
	t.Run("epoch", func(t *testing.T) {
		if got := unixSecondsOf(t, "1970-01-01T00:00:00Z"); got != 0 {
			t.Fatalf("epoch = %d", got)
		}
	})
	t.Run("known instants", func(t *testing.T) {
		for raw, want := range map[string]int64{
			"2001-09-09T01:46:40Z": 1_000_000_000,
			"2024-01-01T00:00:00Z": newYear2024,
			"2038-01-19T03:14:07Z": 2_147_483_647,
			"2038-01-19T03:14:08Z": 2_147_483_648,
			"2024-01-01T01:02:03Z": newYear2024 + 3_600 + 120 + 3,
			"2024-12-31T23:59:59Z": newYear2024 + 366*86_400 - 1,
		} {
			if got := unixSecondsOf(t, raw); got != want {
				t.Errorf("%s = %d, want %d", raw, got, want)
			}
		}
	})
	t.Run("leap years", func(t *testing.T) {
		if got := unixSecondsOf(t, "2000-02-29T00:00:00Z"); got != 951_782_400 {
			t.Fatalf("2000-02-29 = %d", got)
		}
		if got := unixSecondsOf(t, "2024-02-29T12:00:00Z"); got != 1_709_208_000 {
			t.Fatalf("2024-02-29 = %d", got)
		}
		for _, absent := range []string{"1900-02-29T00:00:00Z", "2100-02-29T00:00:00Z", "2023-02-29T00:00:00Z", "2024-02-30T00:00:00Z"} {
			wantContains(t, rejection(t, absent), "day is out of range")
		}
		if !isLeapYear(2000) || !isLeapYear(2024) || !isLeapYear(1600) || isLeapYear(1900) || isLeapYear(2100) || isLeapYear(2023) {
			t.Fatal("leap rule")
		}
		unixSecondsOf(t, "1900-02-28T00:00:00Z")
		unixSecondsOf(t, "1900-03-01T00:00:00Z")
	})
	t.Run("month lengths", func(t *testing.T) {
		for _, last := range []string{"2023-01-31T00:00:00Z", "2023-04-30T00:00:00Z", "2023-06-30T00:00:00Z", "2023-09-30T00:00:00Z", "2023-11-30T00:00:00Z", "2023-12-31T00:00:00Z"} {
			instantOf(t, last)
		}
		for _, overrun := range []string{"2023-04-31T00:00:00Z", "2023-06-31T00:00:00Z", "2023-09-31T00:00:00Z", "2023-11-31T00:00:00Z", "2023-01-32T00:00:00Z", "2023-01-00T00:00:00Z"} {
			wantContains(t, rejection(t, overrun), "day is out of range")
		}
		for _, m := range []string{"2023-00-10T00:00:00Z", "2023-13-10T00:00:00Z"} {
			wantContains(t, rejection(t, m), "month is out of range")
		}
		if d := unixSecondsOf(t, "2024-01-01T00:00:00Z") - unixSecondsOf(t, "2023-12-31T00:00:00Z"); d != 86_400 {
			t.Fatalf("Dec 31 to Jan 1 = %d", d)
		}
	})
	t.Run("nanosecond precision", func(t *testing.T) {
		for raw, want := range map[string]uint32{
			"2024-01-01T00:00:00.5Z":               500_000_000,
			"2024-01-01T00:00:00.001Z":             1_000_000,
			"2024-01-01T00:00:00.000001Z":          1_000,
			"2024-01-01T00:00:00.000000001Z":       1,
			"2024-01-01T00:00:00.123456789Z":       123_456_789,
			"2024-01-01T00:00:00.1234567891Z":      123_456_789,
			"2024-01-01T00:00:00.999999999999999Z": 999_999_999,
			"2024-01-01T00:00:00.0000000009Z":      0,
			"2024-01-01T00:00:00.250Z":             250_000_000,
			"2024-01-01T02:00:00.250+02:00":        250_000_000,
			"2024-01-01T00:00:00.000000000000000Z": 0,
		} {
			s, n := instantOf(t, raw)
			if n != want || s != newYear2024 {
				t.Errorf("%s = (%d, %d), want (%d, %d)", raw, s, n, newYear2024, want)
			}
		}
	})
	t.Run("offsets", func(t *testing.T) {
		for raw, want := range map[string]int64{
			"2024-01-01T00:00:00Z":      newYear2024,
			"2024-01-01T00:00:00z":      newYear2024,
			"2024-01-01T02:00:00+02:00": newYear2024,
			"2023-12-31T18:30:00-05:30": newYear2024,
			"2024-01-01T14:00:00+14:00": newYear2024,
			"2024-01-01T00:00:00+00:00": newYear2024,
			"2024-01-01T00:00:00-00:00": newYear2024,
			"2024-01-01T00:00:00+00:45": newYear2024 - 45*60,
			"2024-01-01T00:30:00-23:59": newYear2024 + 30*60 + 23*3_600 + 59*60,
		} {
			if got := unixSecondsOf(t, raw); got != want {
				t.Errorf("%s = %d, want %d", raw, got, want)
			}
		}
		wantContains(t, rejection(t, "2024-01-01T00:00:00+24:00"), "offset hour is out of range")
		wantContains(t, rejection(t, "2024-01-01T00:00:00+01:60"), "offset minute is out of range")
	})
	t.Run("separators", func(t *testing.T) {
		for _, raw := range []string{"2024-01-01T00:00:00Z", "2024-01-01t00:00:00Z", "2024-01-01 00:00:00Z"} {
			if got := unixSecondsOf(t, raw); got != newYear2024 {
				t.Errorf("%s = %d", raw, got)
			}
		}
		if s, n := instantOf(t, "2024-01-01 00:00:00.5z"); s != newYear2024 || n != 500_000_000 {
			t.Fatalf("composed = %d, %d", s, n)
		}
		for _, wrong := range []string{"2024-01-01_00:00:00Z", "2024-01-01X00:00:00Z", "2024-01-01-00:00:00Z"} {
			wantContains(t, rejection(t, wrong), "expected YYYY-MM-DD")
		}
	})
	t.Run("leap second", func(t *testing.T) {
		msg := rejection(t, "2016-12-31T23:59:60Z")
		wantContains(t, msg, "second is out of range")
		wantContains(t, msg, "leap second")
		if s := (FileTimestamp{raw: "2016-12-31T23:59:60Z"}).String(); s != "2016-12-31T23:59:60Z" {
			t.Fatalf("String = %q", s)
		}
		unixSecondsOf(t, "2016-12-31T23:59:59Z")
	})
	t.Run("before 1970", func(t *testing.T) {
		for raw, want := range map[string]int64{
			"1969-12-31T23:59:59Z": -1,
			"1969-01-01T00:00:00Z": -31_536_000,
			"1900-01-01T00:00:00Z": -2_208_988_800,
			"0000-01-01T00:00:00Z": -62_167_219_200,
		} {
			if got := unixSecondsOf(t, raw); got != want {
				t.Errorf("%s = %d, want %d", raw, got, want)
			}
		}
		if s, n := instantOf(t, "1969-12-31T23:59:59.5Z"); s != -1 || n != 500_000_000 {
			t.Fatalf("half a second before = %d, %d", s, n)
		}
		half := FileTimestamp{raw: "1969-12-31T23:59:59.5Z"}
		if n, err := half.UnixNanos(); err != nil || n != -500_000_000 {
			t.Fatalf("UnixNanos = %d, %v", n, err)
		}
		if tm, err := half.Time(); err != nil || !tm.Equal(time.Unix(0, 0).Add(-500*time.Millisecond)) {
			t.Fatalf("Time = %v, %v", tm, err)
		}
	})
	t.Run("int64 nanosecond range", func(t *testing.T) {
		// The two ends of an int64 of nanoseconds, and one nanosecond past
		// each: inside parses, outside is a KindDecode, never a wrapped value.
		for raw, want := range map[string]int64{
			"2262-04-11T23:47:16.854775807Z": 9_223_372_036_854_775_807,
			"1677-09-21T00:12:43.145224192Z": -9_223_372_036_854_775_808,
		} {
			got, err := (FileTimestamp{raw: raw}).UnixNanos()
			if err != nil || got != want {
				t.Errorf("UnixNanos(%s) = %d, %v; want %d", raw, got, err, want)
			}
		}
		for _, raw := range []string{"2262-04-11T23:47:16.854775808Z", "1677-09-21T00:12:43.145224191Z", "0000-01-01T00:00:00Z", "9999-12-31T23:59:59Z", "1600-01-01T00:00:00Z"} {
			ts := FileTimestamp{raw: raw}
			_, err := ts.UnixNanos()
			var e *Error
			if !errors.As(err, &e) || e.Kind != KindDecode {
				t.Errorf("UnixNanos(%s) = %v, want KindDecode", raw, err)
				continue
			}
			wantContains(t, err.Error(), "outside the range")
			if _, err := ts.Time(); err != nil {
				t.Errorf("Time(%s) must still resolve: %v", raw, err)
			}
		}
	})
	t.Run("unreadable", func(t *testing.T) {
		cases := []struct{ raw, what string }{
			{"", "empty"},
			{"2024-01-01", "a date with no time"},
			{"2024-01-01T00:00:00", "a time with no offset"},
			{"2024-01-01 00:00:00", "a SQL-style local time"},
			{"00:00:00Z", "a time with no date"},
			{"1704067200", "epoch seconds"},
			{"2024-1-1T00:00:00Z", "unpadded date fields"},
			{"2024-01-01T0:00:00Z", "an unpadded hour"},
			{"2024-01-01T00:00:00+0200", "an offset without its colon"},
			{"2024-01-01T00:00:00+02", "an offset with no minutes"},
			{"2024-01-01T00:00:00Z ", "a trailing space"},
			{"2024-01-01T00:00:00Zulu", "trailing text"},
			{" 2024-01-01T00:00:00Z", "a leading space"},
			{"2024-01-01T00:00:00.Z", "a decimal point with no digits"},
			{"2024-01-01T00:00:00,5Z", "a comma for the decimal point"},
			{"2024-01-01T24:00:00Z", "hour 24"},
			{"2024-01-01T00:60:00Z", "minute 60"},
			{"2024/01/01T00:00:00Z", "slashes for dashes"},
			{"not a timestamp at all", "prose"},
			{"20240101T000000Z", "the basic ISO 8601 format"},
			{"2024-01-01T00:00:0あZ", "a multi-byte character mid-field"},
			{"+024-01-01T00:00:00Z", "a signed year"},
		}
		for _, c := range cases {
			msg := rejection(t, c.raw)
			if !strings.HasPrefix(msg, "failed to decode file timestamp: ") {
				t.Errorf("%s: context first, got %q", c.what, msg)
			}
			wantContains(t, msg, fmt.Sprintf("%q", c.raw))
		}
		wantContains(t, rejection(t, "2024-01-01T24:00:00Z"), "hour is out of range")
		wantContains(t, rejection(t, "2024-01-01T00:60:00Z"), "minute is out of range")
		wantContains(t, rejection(t, "2024-01-01T00:00:00"), "expected a Z or +hh:mm offset")
	})
	t.Run("long value quoted up to the bound", func(t *testing.T) {
		msg := rejection(t, strings.Repeat("9", 4096))
		if len(msg) >= maxQuotedTimestampChars+200 {
			t.Fatalf("message is %d bytes", len(msg))
		}
		wantContains(t, msg, "(truncated)")
		if msg := rejection(t, "2024-01-01T00:00:00.123456789012+02:00 (Europe/Paris)"); strings.Contains(msg, "(truncated)") {
			t.Fatalf("a timestamp-sized value is quoted whole: %q", msg)
		}
	})
}

func TestFileTimestampKeepsTheServersText(t *testing.T) {
	for _, raw := range []string{"2024-01-01T00:00:00Z", "2024-01-01 00:00:00", "01/01/2024 00:00:00 CET", "1704067200", ""} {
		ts := FileTimestamp{raw: raw}
		if ts.String() != raw || fmt.Sprint(ts) != raw {
			t.Errorf("String() = %q, want %q", ts.String(), raw)
		}
	}
}

func TestFileTimestampEqualityIsOverTheRawString(t *testing.T) {
	utc := FileTimestamp{raw: "2024-01-01T00:00:00Z"}
	offset := FileTimestamp{raw: "2024-01-01T02:00:00+02:00"}
	if utc == offset {
		t.Fatal("two spellings must not compare equal")
	}
	a, _ := utc.UnixNanos()
	b, _ := offset.UnixNanos()
	if a != b {
		t.Fatalf("same instant: %d vs %d", a, b)
	}
	if utc != (FileTimestamp{raw: "2024-01-01T00:00:00Z"}) {
		t.Fatal("same text must be equal")
	}
}

func TestFileTimestampTimeKeepsTheOffset(t *testing.T) {
	for raw, want := range map[string]string{
		"2024-03-01T12:30:45.5+02:00":   "2024-03-01T12:30:45.5+02:00",
		"2024-01-01T00:00:00Z":          "2024-01-01T00:00:00Z",
		"2024-01-01t00:00:00z":          "2024-01-01T00:00:00Z",
		"2024-01-01T00:00:00-00:00":     "2024-01-01T00:00:00Z",
		"2023-12-31T18:30:00.250-05:30": "2023-12-31T18:30:00.25-05:30",
	} {
		tm, err := (FileTimestamp{raw: raw}).Time()
		if err != nil {
			t.Fatalf("Time(%s): %v", raw, err)
		}
		if got := tm.Format(time.RFC3339Nano); got != want {
			t.Errorf("Time(%s) formats as %s, want %s", raw, got, want)
		}
	}
}

func TestDaysFromCivil(t *testing.T) {
	for _, c := range []struct {
		y    int64
		m, d uint32
		want int64
	}{{1970, 1, 1, 0}, {1969, 12, 31, -1}, {1970, 1, 2, 1}, {2024, 1, 1, newYear2024 / 86_400}} {
		if got := daysFromCivil(c.y, c.m, c.d); got != c.want {
			t.Errorf("daysFromCivil(%d-%d-%d) = %d, want %d", c.y, c.m, c.d, got, c.want)
		}
	}
	if d := daysFromCivil(2000, 3, 1) - daysFromCivil(1600, 3, 1); d != 146_097 {
		t.Fatalf("one era = %d", d)
	}
	if d := daysFromCivil(2001, 1, 1) - daysFromCivil(2000, 1, 1); d != 366 {
		t.Fatalf("2000 = %d days", d)
	}
	if d := daysFromCivil(1901, 1, 1) - daysFromCivil(1900, 1, 1); d != 365 {
		t.Fatalf("1900 = %d days", d)
	}
}
