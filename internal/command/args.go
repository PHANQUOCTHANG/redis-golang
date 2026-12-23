package command

import "math"

// Error replies shared by many commands, word for word as Redis sends them.
const (
	ErrWrongType  = "WRONGTYPE Operation against a key holding the wrong kind of value"
	ErrNotInteger = "ERR value is not an integer or out of range"
	ErrNotFloat   = "ERR value is not a valid float"
	ErrSyntax     = "ERR syntax error"
	ErrNoSuchKey  = "ERR no such key"
	ErrDBIndex    = "ERR DB index is out of range"
	// The typo is Redis'.
	errLongRange      = "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807"
	ErrStringTooLarge = "ERR string exceeds maximum allowed size (proto-max-bulk-len)"
)

// MaxStringLen is Redis' default proto-max-bulk-len: no string value may
// grow beyond it (APPEND, SETRANGE).
const MaxStringLen = 512 << 20

// ParseInt parses b like Redis' string2ll: an optional '-', then digits
// with no leading zero ("0" alone is fine). No '+', no spaces, at most 20
// bytes. INCR and every integer argument use these rules, so "01" or " 1"
// are rejected exactly as Redis rejects them.
func ParseInt(b []byte) (int64, bool) {
	n := len(b)
	if n == 0 || n >= 21 {
		return 0, false
	}
	if n == 1 && b[0] == '0' {
		return 0, true
	}
	i, neg := 0, false
	if b[0] == '-' {
		neg, i = true, 1
		if n == 1 {
			return 0, false
		}
	}
	if b[i] < '1' || b[i] > '9' {
		return 0, false
	}
	var v uint64
	for ; i < n; i++ {
		d := b[i]
		if d < '0' || d > '9' {
			return 0, false
		}
		if v > (math.MaxUint64-uint64(d-'0'))/10 {
			return 0, false
		}
		v = v*10 + uint64(d-'0')
	}
	if neg {
		if v > uint64(math.MaxInt64)+1 {
			return 0, false
		}
		return -int64(v), true
	}
	if v > math.MaxInt64 {
		return 0, false
	}
	return int64(v), true
}

// equalFold reports whether b equals the lowercase ASCII word s, ignoring case.
func equalFold(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := range b {
		c := b[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != s[i] {
			return false
		}
	}
	return true
}
