package glob

import (
	"strings"
	"testing"
	"time"
)

func TestMatch(t *testing.T) {
	tests := []struct {
		pattern, s string
		want       bool
	}{
		{"*", "", false}, // as in Redis; KEYS and SCAN special-case "*"
		{"*", "anything", true},
		{"", "", true},
		{"", "a", false},
		{"a", "", false},
		{"hello", "hello", true},
		{"hello", "hell", false},
		{"h?llo", "hello", true},
		{"h?llo", "hllo", false},
		{"h*llo", "hllo", true},
		{"h*llo", "heeeello", true},
		{"h*llo", "hellox", false},
		{"*llo", "hello", true},
		{"he*", "hello", true},
		{"**", "x", true},
		{"a**b", "ab", true},
		{"a*b*c", "aXbYc", true},
		{"a*b*c", "aXbYd", false},
		{"h[ae]llo", "hello", true},
		{"h[ae]llo", "hallo", true},
		{"h[ae]llo", "hillo", false},
		{"h[^e]llo", "hallo", true},
		{"h[^e]llo", "hello", false},
		{"h[a-b]llo", "hbllo", true},
		{"h[a-b]llo", "hcllo", false},
		{"h[b-a]llo", "hallo", true}, // reversed range is swapped
		{"[a-]", "]", true},          // C quirk: the range ends at ']'
		{`h\*llo`, "h*llo", true},
		{`h\*llo`, "hello", false},
		{`[\]]`, "]", true},
		{`[\-]`, "-", true},
		{`a\`, "a\\", true},
		{"[abc", "a", true}, // unclosed set: rest of the pattern is the set
		{"[abc", "d", false},
		{"[abc", "ab", false},
		{"[^abc", "d", true},
		{"[", "x", false},
		{"[]", "]", false},
		{"user:*:name", "user:42:name", true},
		{"user:*:name", "user:42:age", false},
		{"*\x00*", "a\x00b", true},
	}
	for _, tt := range tests {
		if got := MatchString(tt.pattern, tt.s); got != tt.want {
			t.Errorf("Match(%q, %q) = %v, want %v", tt.pattern, tt.s, got, tt.want)
		}
	}
}

// A pattern built to explode a naive backtracking matcher returns quickly.
func TestMatchPathologicalPattern(t *testing.T) {
	pattern := strings.Repeat("a*", 30) + "b"
	s := strings.Repeat("a", 60)
	start := time.Now()
	if MatchString(pattern, s) {
		t.Fatal("should not match")
	}
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Fatalf("took %v", took)
	}
}

func FuzzMatch(f *testing.F) {
	f.Add("h*[a-z]?\\x[^", "hello")
	f.Fuzz(func(t *testing.T, pattern, s string) {
		MatchString(pattern, s) // must not panic
	})
}
