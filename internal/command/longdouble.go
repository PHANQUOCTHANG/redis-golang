package command

import (
	"math/big"
	"strings"
)

// INCRBYFLOAT in Redis parses with strtold and adds in C `long double`: on
// x86-64 that is the x87 80-bit format, a 64-bit mantissa with round to
// nearest even. float64 would give visibly different answers (0.1 + 0.2 is
// 0.30000000000000004 in float64, but "0.3" in Redis; 1e308 + 1e308 is +Inf
// in float64 but finite in Redis). big.Float at 64 bits of precision
// reproduces the x87 arithmetic exactly; the exponent range is checked by
// hand.

const (
	ldPrec = 64
	// big.Float.MantExp gives x = mant × 2^exp with 0.5 ≤ |mant| < 1.
	ldMaxExp = 16384  // largest finite long double is just below 2^16384
	ldMinExp = -16444 // smallest denormal is 2^-16445
	// Redis' MAX_LONG_DOUBLE_CHARS: longer input is not a number.
	ldMaxChars = 5 * 1024
)

func newLongDouble() *big.Float {
	return new(big.Float).SetPrec(ldPrec)
}

// parseLongDouble parses b like Redis' string2ld: what strtold accepts
// (decimal, hex floats, "inf", "infinity", an optional sign), the whole
// input, no leading space, no NaN, and no value that overflows or
// underflows a long double (strtold's ERANGE).
func parseLongDouble(b []byte) (*big.Float, bool) {
	if len(b) == 0 || len(b) >= ldMaxChars {
		return nil, false
	}
	s := string(b)
	body := s
	if body[0] == '+' || body[0] == '-' {
		body = body[1:]
	}
	lower := strings.ToLower(body)
	if lower == "inf" || lower == "infinity" {
		return newLongDouble().SetInf(s[0] == '-'), true
	}
	// big.Float accepts some syntax that strtold does not.
	if body == "" || strings.ContainsRune(s, '_') || strings.HasPrefix(lower, "0b") ||
		strings.HasPrefix(lower, "0o") || strings.HasPrefix(lower, "inf") || strings.HasPrefix(lower, "nan") {
		return nil, false
	}
	f, _, err := big.ParseFloat(s, 0, ldPrec, big.ToNearestEven)
	if err != nil {
		return nil, false
	}
	if f.Sign() != 0 {
		if exp := f.MantExp(nil); exp > ldMaxExp || exp < ldMinExp {
			return nil, false
		}
	}
	return f, true
}

// addLongDouble returns a+b, ok=false if the result is NaN or infinite.
func addLongDouble(a, b *big.Float) (*big.Float, bool) {
	if a.IsInf() || b.IsInf() {
		return nil, false // inf+x is inf, inf-inf is NaN: both rejected
	}
	sum := newLongDouble().Add(a, b)
	if sum.Sign() != 0 && sum.MantExp(nil) > ldMaxExp {
		return nil, false
	}
	return sum, true
}

// formatLongDouble prints f as Redis' ld2string in LD_STR_HUMAN mode:
// printf("%.17Lf"), then trailing zeros and a trailing dot removed, and
// "-0" turned into "0".
func formatLongDouble(f *big.Float) []byte {
	s := f.Text('f', 17)
	if strings.IndexByte(s, '.') >= 0 {
		s = strings.TrimRight(s, "0")
		s = strings.TrimSuffix(s, ".")
	}
	if s == "-0" {
		s = "0"
	}
	return []byte(s)
}
