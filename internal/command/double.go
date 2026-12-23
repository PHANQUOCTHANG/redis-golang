package command

import (
	"math"
	"strconv"
	"strings"

	"github.com/PHANQUOCTHANG/redis-golang/internal/fpconv"
)

// Sorted set scores are float64 (C double). Redis reads them with C's
// strtod and prints them with its own d2string; Go's strconv differs from
// both in small ways, handled here so replies match byte for byte.

// cStrtod parses s like C's strtod when the whole string must be consumed.
// rangeErr reports what strtod signals with ERANGE: an overflow to ±Inf,
// or an underflow to zero.
//
// Differences from strconv.ParseFloat smoothed over: C rejects '_' digit
// separators, and accepts a hex float without a 'p' exponent ("0x10").
func cStrtod(s string) (f float64, rangeErr, ok bool) {
	if strings.IndexByte(s, '_') >= 0 {
		return 0, false, false
	}
	body := strings.TrimLeft(s, "+-")
	hex := len(body) > 1 && body[0] == '0' && (body[1] == 'x' || body[1] == 'X')
	if hex && !strings.ContainsAny(body, "pP") {
		s += "p0"
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		if ne, isNum := err.(*strconv.NumError); isNum && ne.Err == strconv.ErrRange {
			return f, true, true // ±Inf
		}
		return 0, false, false
	}
	if f == 0 && nonZeroMantissa(body, hex) {
		return f, true, true // e.g. 1e-400: too small, rounded to 0
	}
	return f, false, true
}

// nonZeroMantissa reports whether the digits before the exponent of a
// float literal (sign removed) are not all zero.
func nonZeroMantissa(body string, hex bool) bool {
	if hex {
		for _, c := range body[2:] {
			switch {
			case c == 'p' || c == 'P':
				return false
			case c != '0' && c != '.':
				return true
			}
		}
		return false
	}
	for _, c := range body {
		switch {
		case c == 'e' || c == 'E':
			return false
		case '1' <= c && c <= '9':
			return true
		}
	}
	return false
}

// parseDouble is Redis' getDoubleFromObject, used for ZADD scores and
// ZINCRBY increments: no leading space, nothing after the number, no
// overflow or underflow to zero, no NaN. "inf" and "-inf" are fine.
func parseDouble(b []byte) (float64, bool) {
	if len(b) == 0 || isCSpace(b[0]) {
		return 0, false
	}
	f, rangeErr, ok := cStrtod(string(b))
	if !ok || math.IsNaN(f) || (rangeErr && (f == 0 || math.IsInf(f, 0))) {
		return 0, false
	}
	return f, true
}

// parseRangeDouble parses one end of a score range like Redis'
// zslParseRange, which calls strtod without checking errno: leading
// spaces are skipped, an empty string is 0, and 1e400 is +inf.
func parseRangeDouble(s string) (float64, bool) {
	if s == "" {
		return 0, true // strtod converts nothing and stops at the end
	}
	t := strings.TrimLeft(s, " \t\n\v\f\r")
	if t == "" {
		return 0, false
	}
	f, _, ok := cStrtod(t)
	if !ok || math.IsNaN(f) {
		return 0, false
	}
	return f, true
}

func isCSpace(c byte) bool {
	return c == ' ' || ('\t' <= c && c <= '\r')
}

// appendDouble formats f as Redis 7.4's d2string does: inf, -inf and nan
// by name, an integral value in [-2^62, 2^62] as an integer, anything else
// with fpconv (see package fpconv). Only the reply to a write can hold -0:
// a sorted set stores it as 0.
func appendDouble(dst []byte, f float64) []byte {
	switch {
	case math.IsInf(f, 1):
		return append(dst, "inf"...)
	case math.IsInf(f, -1):
		return append(dst, "-inf"...)
	case math.IsNaN(f):
		return append(dst, "nan"...)
	case f == 0 && math.Signbit(f):
		return append(dst, "-0"...)
	case f >= -(1<<62) && f <= 1<<62 && f == math.Trunc(f):
		return strconv.AppendInt(dst, int64(f), 10)
	}
	return fpconv.AppendDtoa(dst, f)
}
