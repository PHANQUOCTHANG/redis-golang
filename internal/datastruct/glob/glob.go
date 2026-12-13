// Package glob matches strings against Redis glob-style patterns, used by
// KEYS, SCAN MATCH and (later) PSUBSCRIBE:
//
//   - '*' matches any sequence of bytes
//   - '?' matches any single byte
//   - '[abc]' one byte of the set, '[^abc]' one byte not in it, '[a-z]' a range
//   - '\x' matches the byte x literally
//
// It is a port of Redis' stringmatchlen, edge cases included: an unclosed
// '[' matches against the rest of the pattern as a set, a reversed range
// [z-a] is swapped, recursion on '*' is bounded, and "*" does not match the
// empty string (KEYS and SCAN special-case the pattern "*").
package glob

// maxNesting bounds the recursion on '*' (Redis: 1000), so a pattern like
// "a*a*a*...b" cannot take exponential time.
const maxNesting = 1000

// Match reports whether s matches pattern.
func Match(pattern, s []byte) bool {
	skipLonger := false
	return match(pattern, s, &skipLonger, 0)
}

// MatchString is Match for strings.
func MatchString(pattern, s string) bool {
	return Match([]byte(pattern), []byte(s))
}

// at returns p[i], or 0 past the end: the C code reads the terminating NUL
// at those places, and this keeps its behaviour.
func at(p []byte, i int) byte {
	if i < len(p) {
		return p[i]
	}
	return 0
}

func match(p, s []byte, skipLonger *bool, nesting int) bool {
	if nesting > maxNesting {
		return false
	}
	for len(p) > 0 && len(s) > 0 {
		switch p[0] {
		case '*':
			for len(p) > 1 && p[1] == '*' {
				p = p[1:]
			}
			if len(p) == 1 {
				return true
			}
			for len(s) > 0 {
				if match(p[1:], s, skipLonger, nesting+1) {
					return true
				}
				if *skipLonger {
					return false
				}
				s = s[1:]
			}
			// The rest of the pattern matches nowhere in the rest of the
			// string, so no earlier '*' can help by matching more.
			*skipLonger = true
			return false

		case '?':
			s = s[1:]

		case '[':
			p = p[1:]
			not := at(p, 0) == '^'
			if not {
				p = p[1:]
			}
			matched := false
			for {
				switch {
				case at(p, 0) == '\\' && len(p) >= 2:
					p = p[1:]
					if p[0] == s[0] {
						matched = true
					}
				case at(p, 0) == ']':
					goto endSet
				case len(p) == 0:
					// Unclosed set: step back so the advance below ends the pattern.
					p = nil
					goto endSetUnclosed
				case len(p) >= 3 && p[1] == '-':
					lo, hi := p[0], p[2]
					if lo > hi {
						lo, hi = hi, lo
					}
					p = p[2:]
					if lo <= s[0] && s[0] <= hi {
						matched = true
					}
				default:
					if p[0] == s[0] {
						matched = true
					}
				}
				p = p[1:]
			}
		endSet:
			if not {
				matched = !matched
			}
			if !matched {
				return false
			}
			s = s[1:]
			p = p[1:] // past ']'
			goto next
		endSetUnclosed:
			if not {
				matched = !matched
			}
			if !matched {
				return false
			}
			s = s[1:]
			goto next

		case '\\':
			if len(p) >= 2 {
				p = p[1:]
			}
			fallthrough
		default:
			if p[0] != s[0] {
				return false
			}
			s = s[1:]
		}
		p = p[1:]
	next:
		if len(s) == 0 {
			for len(p) > 0 && p[0] == '*' {
				p = p[1:]
			}
			break
		}
	}
	return len(p) == 0 && len(s) == 0
}
