package rociadb

import (
	"fmt"
	"math"
	"time"
	"unicode/utf8"
)

// fileTimestampContext is the Message of the [KindDecode] error that
// [FileTimestamp.Time] and [FileTimestamp.UnixNanos] report. Both run the
// same parser, so a caller matching on it sees one value from either.
const fileTimestampContext = "file timestamp"

// maxQuotedTimestampChars is how much of an unparseable timestamp the decode
// error quotes. The value is the server's, so its length is not to be
// trusted: a megabyte in created_at must not turn every log line about it
// into a megabyte. A date, a time, nine fractional digits and a ±hh:mm
// offset is 35 characters, so a realistic mistake is quoted whole.
const maxQuotedTimestampChars = 64

// FileTimestamp is a timestamp on [FileMetadata], kept as the server wrote
// it and parsed only on demand.
//
// The wire field behind it is a plain string, and nothing in the schema says
// which format the server writes it in. So a [Client.StatFile] call does not
// bet on a guess: the value holds the server's own text, which
// [FileTimestamp.String] hands back verbatim, and parses it only when asked
// for an instant through [FileTimestamp.Time] or [FileTimestamp.UnixNanos].
// A server whose format cannot be read costs those two methods and nothing
// else.
//
// # The format it parses
//
// RFC 3339:
//
//	2026-09-19T14:03:07Z
//	2026-09-19T14:03:07.250Z
//	2026-09-19 14:03:07.123456789+02:00
//	2026-09-19t14:03:07-05:30
//
// Precisely: a four-digit year, month and day separated by "-"; a "T"
// (either case) or a single space; two-digit hours, minutes and seconds
// separated by ":"; optionally a "." and any number of fractional digits, of
// which the first nine are kept and the rest truncated rather than rounded;
// then either "Z" (either case) or a ±hh:mm offset. Every field is
// range-checked against the proleptic Gregorian calendar (2000-02-29 is a
// date, 1900-02-29 and 2100-02-29 are not), and anything else is rejected,
// including a missing offset, an unpadded field, a ±hhmm offset without its
// colon, and trailing text of any kind.
//
// Two deliberate decisions, both of which a caller can work around by
// parsing [FileTimestamp.String] themselves:
//
//   - A leap second is rejected. RFC 3339 allows ":60"; Unix time has no
//     distinct instant to map it to, so it is refused rather than moved by a
//     second.
//   - An instant before 1970 is supported: [FileTimestamp.Time] returns it
//     and [FileTimestamp.UnixNanos] reports a negative number.
//
// # Equality
//
// == compares the raw strings, so two spellings of one instant
// (2026-09-19T00:00:00Z and 2026-09-19T02:00:00+02:00) are not equal.
// Compare [FileTimestamp.UnixNanos] or use [time.Time.Equal] when the instant
// is what matters.
//
// The zero value is an empty timestamp, which does not parse.
type FileTimestamp struct {
	raw string
}

// String returns the timestamp exactly as the server wrote it, parsed or
// not. It is always available, whatever format the server used, and is the
// fallback whenever [FileTimestamp.Time] reports an error.
func (t FileTimestamp) String() string { return t.raw }

// Time returns the instant the timestamp names, parsing [the format above]
// on every call (nothing is cached; the cost is a walk over a couple of
// dozen bytes).
//
// The result carries the timestamp's own offset as a fixed zone (UTC for Z
// or a zero offset), so formatting it with [time.RFC3339Nano] gives back the
// server's spelling up to normalisation: an upper-case T and Z, "Z" for a
// zero offset, and no trailing zeros in the fraction. That is what lets a
// [FileMetadata] read from one file feed [FileTimestamps] for another.
//
// A string that is not that format, including a perfectly good timestamp in
// another one, is a [KindDecode] error with Message "file timestamp"; it
// quotes the offending value (at most 64 characters of it) and says what is
// wrong with it.
//
// [the format above]: FileTimestamp
func (t FileTimestamp) Time() (time.Time, error) {
	seconds, nanos, offset, err := t.instant()
	if err != nil {
		return time.Time{}, err
	}
	loc := time.UTC
	if offset != 0 {
		loc = time.FixedZone("", int(offset))
	}
	return time.Unix(seconds, int64(nanos)).In(loc), nil
}

// UnixNanos returns the instant the timestamp names, in nanoseconds since
// the Unix epoch: negative before it. Fractional digits past the ninth are
// truncated, so the value never claims more precision than it has.
//
// It parses exactly the same format as [FileTimestamp.Time] and fails on the
// same terms, plus one: an int64 of nanoseconds only reaches from 1677-09-21
// to 2262-04-11, and an instant outside that range is a [KindDecode] error
// rather than a wrapped-around number. [FileTimestamp.Time] handles every
// year the parser accepts.
func (t FileTimestamp) UnixNanos() (int64, error) {
	seconds, nanos, _, err := t.instant()
	if err != nil {
		return 0, err
	}
	n, ok := unixNanos(seconds, nanos)
	if !ok {
		return 0, t.decodeError("the instant is outside the range of an int64 of nanoseconds (1677-09-21 to 2262-04-11)")
	}
	return n, nil
}

// instant parses the raw string, mapping the parser's report into the
// public error. The one place the two accessors share, so they cannot
// disagree about what is a valid timestamp.
func (t FileTimestamp) instant() (seconds int64, nanos uint32, offset int64, err error) {
	seconds, nanos, offset, problem := parseRFC3339(t.raw)
	if problem != "" {
		return 0, 0, 0, t.decodeError(problem)
	}
	return seconds, nanos, offset, nil
}

// decodeError is the [KindDecode] error both accessors report: what is
// wrong, and the value it is wrong about, quoted and bounded by
// [maxQuotedTimestampChars].
func (t FileTimestamp) decodeError(problem string) *Error {
	quoted, truncated := t.raw, ""
	if utf8.RuneCountInString(quoted) > maxQuotedTimestampChars {
		runes := []rune(quoted)
		quoted, truncated = string(runes[:maxQuotedTimestampChars]), " (truncated)"
	}
	return decodeError(fileTimestampContext, fmt.Errorf("%q%s: %s", quoted, truncated, problem))
}

// unixNanos is seconds*1e9 + nanos, and false when that does not fit an
// int64.
func unixNanos(seconds int64, nanos uint32) (int64, bool) {
	const perSecond = int64(time.Second)
	n := int64(nanos)
	if seconds >= 0 {
		if seconds > (math.MaxInt64-n)/perSecond {
			return 0, false
		}
		return seconds*perSecond + n, true
	}
	// Count from the second above, which keeps every intermediate value in
	// range: the result is (seconds+1)*1e9 - (1e9-nanos).
	above := seconds + 1
	if above < math.MinInt64/perSecond {
		return 0, false
	}
	v, rest := above*perSecond, perSecond-n
	if v < math.MinInt64+rest {
		return 0, false
	}
	return v - rest, true
}

// misshapen is the problem reported for anything whose shape is wrong, as
// opposed to a field whose value is out of range: one message, because
// "which byte of the layout disagreed" helps nobody read their own
// timestamp.
const misshapen = "expected YYYY-MM-DDThh:mm:ss with a Z or +hh:mm offset"

// parseRFC3339 parses an RFC 3339 timestamp into whole seconds since the
// Unix epoch, a nanosecond remainder (always positive, even before 1970) and
// the offset in seconds east of UTC, or says in a few words why it is not
// one (problem is then non-empty). The grammar it accepts is documented on
// [FileTimestamp].
func parseRFC3339(raw string) (seconds int64, nanos uint32, offset int64, problem string) {
	b := []byte(raw)
	// The date, the separator and the time are a fixed 19 bytes. Stopping at
	// 19 rather than 20 leaves the offset to parseOffset, so the likeliest
	// thing a server that does not speak RFC 3339 sends (a local time,
	// exactly 19 bytes, no offset) is refused by name rather than as a
	// length.
	if len(b) < 19 {
		return 0, 0, 0, misshapen
	}
	if b[4] != '-' || b[7] != '-' || b[13] != ':' || b[16] != ':' {
		return 0, 0, 0, misshapen
	}
	// RFC 3339 section 5.6 spells the separator T, allows t, and lets an
	// implementation accept a space in its place. All three are taken.
	if b[10] != 'T' && b[10] != 't' && b[10] != ' ' {
		return 0, 0, 0, misshapen
	}
	year, ok1 := digits(b[0:4])
	month, ok2 := digits(b[5:7])
	day, ok3 := digits(b[8:10])
	hour, ok4 := digits(b[11:13])
	minute, ok5 := digits(b[14:16])
	second, ok6 := digits(b[17:19])
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 {
		return 0, 0, 0, misshapen
	}
	nanos, rest, problem := parseFraction(b[19:])
	if problem != "" {
		return 0, 0, 0, problem
	}
	offset, problem = parseOffset(rest)
	if problem != "" {
		return 0, 0, 0, problem
	}

	switch {
	case month < 1 || month > 12:
		return 0, 0, 0, "month is out of range"
	case day < 1 || day > daysInMonth(year, month):
		return 0, 0, 0, "day is out of range for that month"
	case hour > 23:
		return 0, 0, 0, "hour is out of range"
	case minute > 59:
		return 0, 0, 0, "minute is out of range"
	case second > 59:
		// 60 is a leap second in RFC 3339, and Unix time has no separate
		// instant for one.
		return 0, 0, 0, "second is out of range (a leap second is not accepted)"
	}
	seconds = daysFromCivil(int64(year), month, day)*86_400 +
		int64(hour)*3_600 + int64(minute)*60 + int64(second) - offset
	return seconds, nanos, offset, ""
}

// digits reads b as a decimal number, rejecting anything that is not an
// ASCII digit: a sign, a space, a letter, or any byte of a multi-byte
// character. Called only on at most four bytes, so it cannot overflow.
func digits(b []byte) (uint32, bool) {
	var v uint32
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + uint32(c-'0')
	}
	return v, true
}

// parseFraction splits the optional fractional seconds off the front of
// rest, returning the nanoseconds they denote and whatever follows them.
//
// Any number of digits is accepted. The first nine are kept and the rest
// truncated, not rounded: rounding would let a value name an instant the
// server never wrote. Fewer than nine are padded on the right, so ".5" is
// half a second rather than five nanoseconds.
func parseFraction(rest []byte) (nanos uint32, tail []byte, problem string) {
	if len(rest) == 0 || rest[0] != '.' {
		return 0, rest, ""
	}
	frac := rest[1:]
	n := 0
	for n < len(frac) && frac[n] >= '0' && frac[n] <= '9' {
		n++
	}
	if n == 0 {
		return 0, nil, "a decimal point must be followed by at least one digit"
	}
	for i := 0; i < 9; i++ {
		var d uint32
		if i < n {
			d = uint32(frac[i] - '0')
		}
		nanos = nanos*10 + d
	}
	return nanos, frac[n:], ""
}

// offsetShape is the problem reported for an offset of the wrong shape,
// including an absent one: the mistake a server formatting local time
// without an offset makes.
const offsetShape = "expected a Z or +hh:mm offset at the end"

// parseOffset reads the whole of rest as a UTC offset, in seconds east of
// UTC. "Z" and "z" are zero. "-00:00", which RFC 3339 gives the separate
// meaning "offset unknown", is read as the zero it numerically is: the
// instant is the same either way. Anything left over after the offset is a
// rejection.
func parseOffset(rest []byte) (int64, string) {
	if len(rest) == 1 && (rest[0] == 'Z' || rest[0] == 'z') {
		return 0, ""
	}
	if len(rest) != 6 || rest[3] != ':' {
		return 0, offsetShape
	}
	var sign int64
	switch rest[0] {
	case '+':
		sign = 1
	case '-':
		sign = -1
	default:
		return 0, offsetShape
	}
	hours, ok1 := digits(rest[1:3])
	minutes, ok2 := digits(rest[4:6])
	if !ok1 || !ok2 {
		return 0, offsetShape
	}
	if hours > 23 {
		return 0, "offset hour is out of range"
	}
	if minutes > 59 {
		return 0, "offset minute is out of range"
	}
	return sign * (int64(hours)*3_600 + int64(minutes)*60), ""
}

// isLeapYear reports whether year is a leap year in the proleptic Gregorian
// calendar: every fourth year, except centuries, except every fourth
// century.
func isLeapYear(year uint32) bool {
	return year%4 == 0 && (year%100 != 0 || year%400 == 0)
}

// daysInMonth is how many days month has in year, or zero for a month
// number that does not exist.
func daysInMonth(year, month uint32) uint32 {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if isLeapYear(year) {
			return 29
		}
		return 28
	default:
		return 0
	}
}

// daysFromCivil is the number of days from the Unix epoch to
// year-month-day in the proleptic Gregorian calendar, negative before
// 1970-01-01 (Howard Hinnant's algorithm). Shifting the year to start in
// March puts the leap day at its end, which turns the leap rule into two
// divisions. An era is 400 years of exactly 146 097 days, and 719 468 is the
// day count from 0000-03-01 to 1970-01-01. month and day must already be
// valid for year.
func daysFromCivil(year int64, month, day uint32) int64 {
	m := int64(month)
	if m <= 2 {
		year--
	}
	era := year
	if era < 0 {
		era -= 399
	}
	era /= 400
	yearOfEra := year - era*400 // [0, 399]
	mp := m - 3
	if m <= 2 {
		mp = m + 9
	}
	dayOfYear := (153*mp+2)/5 + int64(day) - 1                          // [0, 365]
	dayOfEra := yearOfEra*365 + yearOfEra/4 - yearOfEra/100 + dayOfYear // [0, 146096]
	return era*146_097 + dayOfEra - 719_468
}
